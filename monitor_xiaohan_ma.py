# -*- coding: utf-8 -*-
"""
秦川均线回踩买点监测程序

功能：
1. 读取通达信本地日线；
2. 腾讯 / 新浪 / 东方财富实时行情；
3. 复刻主图买点：趋势多头、均线紧凑或发散、回踩、企稳、量能、KDJ；
4. 可选财务过滤、换手率过滤；
5. 盘中候选提醒，收盘正式信号；
6. 本地日志、Windows 弹窗、声音、钉钉机器人。

说明：
- 本程序只做数据扫描和提醒，不构成投资建议。
- 通达信本地 .day 通常是不复权数据；如股票发生除权除息，建议统一使用前复权数据。
- 财务数据接口依赖 akshare/东方财富，若取不到则按配置决定是否放行。
"""

import os
import sys
import re
import time
import traceback
import glob
import json
import struct
import shutil
import zipfile
import ctypes
import threading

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
# 本地 Windows 运行时仍可使用通达信目录；GitHub Actions 中没有该目录，
# 会自动切换到在线行情/日线数据，不影响本地使用。
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
IS_WINDOWS = sys.platform.startswith("win")
# GitHub Actions 与现有 monitor_all_cloud.py 保持一致：下载到当前目录 tdx_data。
# Windows 本地默认仍读取 D:\new_tdx；可用环境变量 TDX_DIR 覆盖。
DEFAULT_LOCAL_DIR = r"D:\new_tdx" if IS_WINDOWS else os.path.join(BASE_DIR, "tdx_data")
TDX_DIR = os.getenv("TDX_DIR", DEFAULT_LOCAL_DIR)

CACHE_DIR = os.getenv("CACHE_DIR", r"D:\tdx_monitor\cache_all" if IS_WINDOWS else os.path.join(BASE_DIR, "cache_all"))
UPDATE_TMP = os.getenv("UPDATE_TMP", r"D:\tdx_monitor\update_tmp" if IS_WINDOWS else os.path.join(BASE_DIR, "update_tmp"))
SIGNAL_LOG = os.getenv("SIGNAL_LOG", r"D:\tdx_monitor\小韩MA信号记录.txt" if IS_WINDOWS else os.path.join(BASE_DIR, "小韩MA信号记录.txt"))
CANDIDATE_LOG = os.getenv("CANDIDATE_LOG", r"D:\tdx_monitor\小韩MA盘中候选.txt" if IS_WINDOWS else os.path.join(BASE_DIR, "小韩MA盘中候选.txt"))
UNIVERSE_FILE = os.getenv("UNIVERSE_FILE", os.path.join(CACHE_DIR, "universe.csv"))
FINANCIAL_FILE = os.getenv("FINANCIAL_FILE", os.path.join(CACHE_DIR, "financial.csv"))
FLOAT_SHARE_FILE = os.getenv("FLOAT_SHARE_FILE", os.path.join(CACHE_DIR, "float_share.csv"))
SEEN_FILE = os.getenv("SEEN_FILE", os.path.join(BASE_DIR, "seen_xiaohan_ma.json"))

# 钉钉机器人；不需要可留空。
# 优先读取环境变量 PUSH_URL / PUSH_TYPE，兼容 GitHub Actions：
# PUSH_TYPE=dingtalk，PUSH_URL=你的钉钉机器人完整地址。
WEBHOOK = os.getenv(
    "PUSH_URL",
    "https://oapi.dingtalk.com/robot/send?access_token=替换为你的access_token"
)
PUSH_TYPE = os.getenv("PUSH_TYPE", "dingtalk").lower()
STRATEGY_TAG = "小韩MA公式"

# 测试模式：None / "买" / "候选" / "匹配"。
# 正式上架默认 None。需要核对指定股票时，可设置环境变量 FORCE_TEST=匹配。
FORCE_TEST = os.getenv("FORCE_TEST") or None
TEST_CODES = [
    x.strip() for x in os.getenv(
        "TEST_CODES", "601018,600626,600801,600519"
    ).split(",") if x.strip()
]
# 云端默认单次扫描；本地默认常驻等待交易时段。
SCAN_ONCE = os.getenv("SCAN_ONCE", "true" if not IS_WINDOWS else "false").lower() in ("1", "true", "yes")
# True：屏蔽交易时段、午间休市和收盘时间限制，立即扫描。
# GitHub Actions 单次运行时直接跳过交易时段等待。
FORCE_TRADING_TIME = os.getenv("FORCE_TRADING_TIME", "false").lower() in ("1", "true", "yes")
if SCAN_ONCE:
    FORCE_TRADING_TIME = True
# 测试时使用腾讯实时行情补全当天盘中K线；若实时接口失败，自动回退本地日线
USE_LOCAL_DATA_IN_TEST = os.getenv("USE_LOCAL_DATA_IN_TEST", "false").lower() in ("1", "true", "yes")
# 云端没有通达信本地文件时，是否允许在线日线兜底。
ALLOW_ONLINE_DAILY = os.getenv("ALLOW_ONLINE_DAILY", "true").lower() in ("1", "true", "yes")
# 云端仓库没有本地财务/流通缓存时，默认跳过这两项过滤，避免接口异常导致全市场无结果。
ENABLE_FINANCIAL_FILTER = os.getenv(
    "ENABLE_FINANCIAL_FILTER",
    "true" if IS_WINDOWS else "false"
).lower() in ("1", "true", "yes")
ENABLE_TURNOVER_FILTER = os.getenv(
    "ENABLE_TURNOVER_FILTER",
    "true" if IS_WINDOWS else "false"
).lower() in ("1", "true", "yes")

SCAN_INTERVAL_SEC = 60
UNIVERSE_REFRESH_SEC = 86400
FINANCIAL_REFRESH_SEC = 86400 * 7
FLOAT_REFRESH_SEC = 86400

# 1：盘中发送候选提醒；0：盘中只记录，不弹窗
ENABLE_INTRADAY_CANDIDATE_ALERT = True

# 1：收盘后只发送正式确认信号；0：盘中候选也可发送
ENABLE_CLOSE_CONFIRM_ALERT = True

# 价格、闪崩过滤
MIN_PRICE = 2.0
FLASH_CRASH_DAYS = 15
FLASH_CRASH_LIMIT = 0.92

# 回踩窗口
PULLBACK_DAYS = 8
PULLBACK_LOW = 0.96
PULLBACK_HIGH = 1.03

# 量能
VOL_MA_SHORT = 5
VOL_MA_LONG = 20
VOL_LOW_RATIO = 0.8
VOL_HIGH_RATIO = 2.5
VOL_RISE_RATIO = 1.05

# KDJ
KDJ_N = 9
KDJ_M1 = 3
KDJ_M2 = 3
KDJ_K_MIN = 45
KDJ_K_MAX = 88

# FILTER(条件,10)
SIGNAL_COOLDOWN_BARS = 10

# 仅扫描主板；如需包含创业板、科创板，可放开下面判断
MAIN_BOARD_ONLY = True

# 自动下载通达信日线
AUTO_UPDATE_LOCAL_DATA = True
VIPDATA_ZIP = "https://data.tdx.com.cn/vipdoc/hsjday.zip"

os.makedirs(CACHE_DIR, exist_ok=True)
os.makedirs(UPDATE_TMP, exist_ok=True)

SENT_FORMAL = set()
SENT_CANDIDATE = set()
LAST_UNIVERSE_UPDATE = 0
LAST_FINANCIAL_UPDATE = 0
LAST_FLOAT_UPDATE = 0
LAST_DATA_UPDATE_DATE = None
LAST_UPDATE_CHECK_DATE = None


# ===================== 基础工具 =====================
def extract_stock_code(path: str) -> str:
    """从多种通达信/压缩包文件名中提取 6 位股票代码。"""
    name = os.path.basename(path).lower()
    m = re.search(r"(\d{6})", name)
    if m:
        return m.group(1)
    digits = re.sub(r"\D", "", name)
    return digits[-6:] if len(digits) >= 6 else ""


def is_main_board(code: str) -> bool:
    code = str(code or "").zfill(6)
    if not MAIN_BOARD_ONLY:
        return code.startswith(("000", "001", "002", "003", "300", "301",
                                "600", "601", "603", "605", "688"))
    return code.startswith(("600", "601", "603", "605",
                            "000", "001", "002", "003"))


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


def trade_date_from_now(dt=None) -> str:
    dt = dt or datetime.now()
    return dt.strftime("%Y-%m-%d")


def is_trading_time():
    if FORCE_TRADING_TIME:
        return True
    now = datetime.now()
    if now.weekday() >= 5:
        return False
    t = now.time()
    return (dtime(9, 25) <= t <= dtime(11, 30)) or (dtime(13, 0) <= t <= dtime(15, 0))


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
    """兼容两种解压结构：
    1. 通达信标准结构：TDX_DIR/vipdoc/sh/lday
    2. hsjday.zip 直接解压：TDX_DIR/sh/lday 或 TDX_DIR/sh
    """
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
        for path in files[-300:]:
            try:
                with open(path, "rb") as f:
                    buf = f.read()
                n = len(buf) // 32
                if n <= 0:
                    continue
                rec = struct.unpack("<IIIIIfII", buf[(n - 1) * 32:n * 32])
                if rec[0] > latest:
                    latest = int(rec[0])
            except Exception:
                continue
    return latest


def local_data_is_fresh():
    latest = get_local_latest_date()
    return latest > 0 and latest >= latest_trade_date_int()


def download_and_update():
    print("开始下载通达信日线数据:", VIPDATA_ZIP, flush=True)
    zip_path = os.path.join(UPDATE_TMP, "hsjday.zip")
    try:
        with requests.get(VIPDATA_ZIP, stream=True, timeout=120,
                           headers={"User-Agent": "Mozilla/5.0"}) as r:
            r.raise_for_status()
            with open(zip_path, "wb") as f:
                for chunk in r.iter_content(1024 * 64):
                    if chunk:
                        f.write(chunk)

        count = 0
        with zipfile.ZipFile(zip_path, "r") as z:
            for name in z.namelist():
                low = name.lower()
                if not low.endswith(".day"):
                    continue
                base = os.path.basename(name)
                base_low = base.lower()
                if base_low.startswith("sh"):
                    dest_dir = tdx_lday_dir("sh")
                    if not os.path.basename(dest_dir).lower() == "lday":
                        dest_dir = os.path.join(TDX_DIR, "vipdoc", "sh", "lday")
                elif base_low.startswith("sz"):
                    dest_dir = tdx_lday_dir("sz")
                    if not os.path.basename(dest_dir).lower() == "lday":
                        dest_dir = os.path.join(TDX_DIR, "vipdoc", "sz", "lday")
                else:
                    continue
                os.makedirs(dest_dir, exist_ok=True)
                dest = os.path.join(dest_dir, base)
                with z.open(name) as src, open(dest, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                count += 1
        print(f"解压覆盖完成，共更新 {count} 个 .day 文件", flush=True)
        try:
            os.remove(zip_path)
        except Exception:
            pass
        return count > 0
    except Exception as e:
        print("下载或解压失败:", e, flush=True)
        return False


def ensure_local_data(force_check=False, reason="启动"):
    global LAST_UPDATE_CHECK_DATE, LAST_DATA_UPDATE_DATE
    today = datetime.now().strftime("%Y-%m-%d")
    if not force_check and LAST_UPDATE_CHECK_DATE == today:
        return True

    print(f"检查本地通达信日线数据({reason})...", flush=True)
    existing_count = 0
    for market in ("sh", "sz"):
        existing_count += len(glob.glob(os.path.join(tdx_lday_dir(market), "*.day")))
    print(f"当前可用日线文件数: {existing_count}", flush=True)

    # GitHub Actions 工作流已经下载并解压，或者本地目录已有大量文件时，
    # 不重复下载 531MB 压缩包。
    if existing_count >= 1000:
        latest = get_local_latest_date()
        print(f"本地已有日线，跳过重复下载；最新日期={latest}", flush=True)
        LAST_UPDATE_CHECK_DATE = today
        if latest > 0:
            LAST_DATA_UPDATE_DATE = today
        return True

    if local_data_is_fresh():
        print(f"本地日线已是最新({get_local_latest_date()})", flush=True)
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


def read_tdx_day(path: str, tail=260):
    if not os.path.exists(path):
        return None
    try:
        with open(path, "rb") as f:
            buf = f.read()
        n = len(buf) // 32
        if n < 80:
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
                rec[6],
            ))
        if len(rows) < 80:
            return None
        df = pd.DataFrame(rows, columns=["date", "open", "high", "low", "close", "volume"])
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


def _name_from_eastmoney():
    """通过东方财富快照获取主板股票名称，失败时返回空字典。"""
    out = {}
    try:
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://quote.eastmoney.com/center/gridlist.html",
        }
        # m:0 t:6 为深市主板；m:1 t:2 为沪市主板。
        for market, board in ((0, 6), (1, 2)):
            for page in range(1, 20):
                url = (
                    "https://push2.eastmoney.com/api/qt/clist/get"
                    f"?pn={page}&pz=1000&po=1&np=1&fltt=2&invt=2"
                    f"&fid=f12&fs=m:{market}+t:{board}"
                    "&fields=f12,f14"
                )
                data = requests.get(url, timeout=15, headers=headers).json()
                items = ((data or {}).get("data") or {}).get("diff") or []
                if not items:
                    break
                for item in items:
                    code = _normalize_code(item.get("f12"))
                    name = str(item.get("f14") or "").strip()
                    if code and name and name != code:
                        out[code] = name
                if len(items) < 1000:
                    break
        return out
    except Exception as e:
        print("东方财富名称获取失败:", e, flush=True)
        return {}


def _name_from_tencent(universe):
    """按当前股票池批量获取名称；不依赖全市场列表接口。"""
    out = {}
    symbols = []
    for code, _ in universe:
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        symbols.append(prefix + code)
    headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"}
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
                    code = _normalize_code(symbol)
                    name = parts[1].strip()
                    if name and name != code:
                        out[code] = name
        except Exception:
            continue
        time.sleep(0.03)
    return out


def load_name_map(universe=None):
    # 东方财富全市场快照优先；失败时按当前股票池走腾讯批量行情。
    name_map = _name_from_eastmoney()
    if name_map:
        print(f"股票名称获取成功: {len(name_map)} 只", flush=True)
        return name_map

    if universe:
        name_map = _name_from_tencent(universe)
        if name_map:
            print(f"腾讯名称获取成功: {len(name_map)} 只", flush=True)
            return name_map

    if ak is None:
        return {}
    try:
        df = ak.stock_zh_a_spot_em()
        if df is None or df.empty:
            return {}
        code_col = name_col = None
        for col in df.columns:
            c = str(col)
            if "代码" in c or c.lower() == "code":
                code_col = col
            if "名称" in c or c.lower() == "name":
                name_col = col
        if not code_col or not name_col:
            return {}
        out = {}
        for _, r in df.iterrows():
            code = _normalize_code(r[code_col])
            name = str(r[name_col]).strip()
            if name and name != code:
                out[code] = name
        return out
    except Exception as e:
        print("拉取名称失败:", e, flush=True)
        return {}


def build_universe(force=False):
    global LAST_UNIVERSE_UPDATE
    # GitHub Actions 中日线来自 hsjday.zip，股票名称不影响指标计算。
    if os.getenv("USE_DAY_FILE_AS_UNIVERSE", "true").lower() in ("1", "true", "yes"):
        print("扫描通达信 day 文件作为股票池...", flush=True)
        code_set = set()
        scanned = 0
        samples = []
        for market in ("sh", "sz"):
            pattern = os.path.join(tdx_lday_dir(market), "*.day")
            files = glob.glob(pattern)
            print(f"{market} 目录扫描文件数: {len(files)}，目录={tdx_lday_dir(market)}", flush=True)
            for path in files:
                scanned += 1
                if len(samples) < 10:
                    samples.append(os.path.basename(path))
                code = extract_stock_code(path)
                if is_main_board(code):
                    code_set.add(code)
        print("文件名样例:", ", ".join(samples), flush=True)
        print("尝试拉取股票名称...", flush=True)
        preliminary = [(code, code) for code in sorted(code_set)]
        name_map = load_name_map(preliminary)
        rows = []
        for code in sorted(code_set):
            name = name_map.get(code, code)
            # 名称接口失败时保留代码；拿到名称后仍过滤 ST。
            if name and is_st(name):
                continue
            rows.append((code, name))
        os.makedirs(os.path.dirname(UNIVERSE_FILE), exist_ok=True)
        pd.DataFrame(rows, columns=["code", "name"]).to_csv(
            UNIVERSE_FILE, index=False, encoding="utf-8-sig"
        )
        LAST_UNIVERSE_UPDATE = time.time()
        print("day 文件股票数:", len(rows), flush=True)
        if name_map:
            print(f"已匹配名称: {sum(name != code for code, name in rows)} 只", flush=True)
        return rows

    if not force and os.path.exists(UNIVERSE_FILE):
        if time.time() - os.path.getmtime(UNIVERSE_FILE) < UNIVERSE_REFRESH_SEC:
            df = pd.read_csv(UNIVERSE_FILE, dtype={"code": str})
            LAST_UNIVERSE_UPDATE = time.time()
            return [(str(r.code).zfill(6), str(r.name)) for r in df.itertuples()]

    print("扫描通达信本地 day 文件...", flush=True)
    code_set = set()
    if TDX_DIR and os.path.isdir(TDX_DIR):
        for market in ("sh", "sz"):
            pattern = os.path.join(tdx_lday_dir(market), "*.day")
            for path in glob.glob(pattern):
                code = extract_stock_code(path)
                if is_main_board(code):
                    code_set.add(code)

    print("本地符合条件代码数:", len(code_set), flush=True)
    if not code_set and not os.path.isdir(TDX_DIR) and ALLOW_ONLINE_DAILY:
        print("未发现通达信本地文件，改用在线股票列表...", flush=True)
        try:
            import akshare as ak
            spot = ak.stock_zh_a_spot_em()
            if spot is not None and not spot.empty:
                for code in spot["代码"].astype(str).str.zfill(6):
                    if is_main_board(code):
                        code_set.add(code)
        except Exception as e:
            print("在线股票列表获取失败，改用常用代码/指定代码:", e, flush=True)
        if not code_set:
            code_set = set(TEST_CODES)
    if not code_set:
        return []

    print("尝试拉取股票名称...", flush=True)
    name_map = load_name_map()
    rows = []
    for code in sorted(code_set):
        name = name_map.get(code, code)
        if is_st(name):
            continue
        rows.append((code, name))

    out = pd.DataFrame(rows, columns=["code", "name"])
    out.to_csv(UNIVERSE_FILE, index=False, encoding="utf-8-sig")
    LAST_UNIVERSE_UPDATE = time.time()
    print("股票列表数量:", len(out), flush=True)
    return rows


# ===================== 财务、流通股本 =====================
def latest_financial_report_dates():
    """生成可用于 stock_yjbb_em 的最近报告期，按由新到旧排序。"""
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
    """
    直接调用东方财富业绩报表接口，避免 akshare 对非标准报告期/空返回的处理差异。
    分页获取全市场；返回净利润、每股净资产，资产负债率不在业绩报表中。
    """
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://data.eastmoney.com/bbsj/yjbb.html",
    }
    for report_date in latest_financial_report_dates():
        report_date_fmt = f"{report_date[:4]}-{report_date[4:6]}-{report_date[6:]}"
        rows = []
        page = 1
        total_pages = 1
        while page <= total_pages:
            url = (
                "https://datacenter-web.eastmoney.com/api/data/v1/get"
                "?sortColumns=UPDATE_DATE,SECURITY_CODE&sortTypes=-1,-1"
                "&reportName=RPT_LICO_FN_CPD&columns=ALL"
                "&filter=(REPORTDATE%3D%27" + report_date_fmt + "%27)"
                f"&pageNumber={page}&pageSize=500&source=WEB&client=WEB"
            )
            try:
                resp = requests.get(url, headers=headers, timeout=15)
                js = resp.json()
                result = js.get("result")
                data = result.get("data") if isinstance(result, dict) else None
                if not data:
                    break
                total_pages = int(result.get("pages") or page)
                rows.extend(data)
                page += 1
                time.sleep(0.05)
            except Exception as e:
                print(f"东方财富报告期 {report_date} 第 {page} 页失败: {e}", flush=True)
                break

        if not rows:
            continue

        df = pd.DataFrame(rows)
        code_col = next((x for x in df.columns if x in ("SECURITY_CODE", "股票代码")), None)
        profit_col = next((x for x in df.columns if x in ("PARENT_NETPROFIT", "净利润-净利润", "归母净利润")), None)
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


def enrich_debt_ratio(df: pd.DataFrame, universe=None, limit=200):
    """
    只对当前股票池补资产负债率，避免为全市场数千只股票逐股请求。
    若当前股票池仍较大，只补前 limit 只；失败不影响净利润、每股净资产过滤。
    """
    if df.empty:
        return df

    pool = set()
    if universe:
        pool = {str(code).zfill(6) for code, _ in universe}
        candidates = df[df["code"].isin(pool) & df["debt_ratio"].isna()]["code"].tolist()
    else:
        candidates = df[df["debt_ratio"].isna()]["code"].tolist()

    candidates = list(dict.fromkeys(candidates))[:limit]
    if not candidates:
        return df

    print(f"尝试补全 {len(candidates)} 只股票的资产负债率（仅当前股票池前 {limit} 只）...", flush=True)
    debt_map = {}
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://emweb.securities.eastmoney.com/",
    }

    report_dates = latest_financial_report_dates()
    for code in candidates:
        try:
            latest = None
            for report_date in report_dates:
                report_date_fmt = f"{report_date[:4]}-{report_date[4:6]}-{report_date[6:]}"
                url = (
                    "https://datacenter.eastmoney.com/securities/api/data/v1/get"
                    "?reportName=RPT_DMSK_FN_BALANCE&columns=ALL"
                    f"&filter=(SECURITY_CODE%3D%22{code}%22)"
                    f"(REPORT_DATE%3D%27{report_date_fmt}%27)"
                    "&pageNumber=1&pageSize=1&source=HSF10&client=PC"
                )
                js = requests.get(url, headers=headers, timeout=10).json()
                data = (js.get("result") or {}).get("data") or []
                if data:
                    latest = data[0]
                    break
            if latest is None:
                continue
            # 资产负债率 = 总负债 / 总资产，取最新可得报告期
            total_liab = safe_float(latest.get("TOTAL_LIABILITIES"))
            total_assets = safe_float(latest.get("TOTAL_ASSETS"))
            if total_assets > 0:
                debt_map[code] = total_liab / total_assets * 100.0
            time.sleep(0.03)
        except Exception:
            continue

    if debt_map:
        df["debt_ratio"] = df["code"].map(lambda x: debt_map.get(x, np.nan)).fillna(df["debt_ratio"])
    return df


def refresh_financial(force=False, universe=None):
    global LAST_FINANCIAL_UPDATE
    if not force and os.path.exists(FINANCIAL_FILE):
        if time.time() - os.path.getmtime(FINANCIAL_FILE) < FINANCIAL_REFRESH_SEC:
            return pd.read_csv(FINANCIAL_FILE, dtype={"code": str})

    print("刷新财务数据...", flush=True)
    columns = ["code", "report_date", "net_profit", "equity", "bps", "debt_ratio"]

    # 首选：直接调用东方财富业绩报表，自动尝试最近几个季度报告期
    try:
        out, report_date = fetch_financial_eastmoney_direct()
        if not out.empty:
            # 业绩报表没有总净资产时，可用每股净资产*总股本估算；这里仅作兜底
            if out["equity"].isna().all() and out["bps"].notna().any():
                share_map = {}
                # 流通股本不是总股本；这里不用它强行算净资产，避免口径错误
                pass
            out = enrich_debt_ratio(out, universe=universe)
            out.to_csv(FINANCIAL_FILE, index=False, encoding="utf-8-sig")
            LAST_FINANCIAL_UPDATE = time.time()
            print(f"财务数据数量: {len(out)}，报告期: {report_date}", flush=True)
            return out
    except Exception as e:
        print("东方财富财务接口失败:", e, flush=True)

    # 兜底：akshare 的 stock_yjbb_em，必须传标准报告期末，不能传今天日期
    if ak is not None:
        for report_date in latest_financial_report_dates():
            try:
                df = ak.stock_yjbb_em(date=report_date)
                if df is None or df.empty:
                    continue

                code_col = "股票代码" if "股票代码" in df.columns else None
                profit_col = next((x for x in df.columns if "净利润" in str(x) and "同比" not in str(x)), None)
                bvps_col = "每股净资产" if "每股净资产" in df.columns else None
                if not code_col or not profit_col:
                    continue

                out = pd.DataFrame({
                    "code": df[code_col].astype(str).str.extract(r"(\d{6})")[0].str.zfill(6),
                    "report_date": report_date,
                    "net_profit": pd.to_numeric(df[profit_col], errors="coerce"),
                    "equity": np.nan,
                    "bps": pd.to_numeric(df[bvps_col], errors="coerce") if bvps_col else np.nan,
                    "debt_ratio": np.nan,
                })
                out = out.dropna(subset=["code"]).drop_duplicates("code", keep="last")
                out = enrich_debt_ratio(out, universe=universe)
                out.to_csv(FINANCIAL_FILE, index=False, encoding="utf-8-sig")
                LAST_FINANCIAL_UPDATE = time.time()
                print(f"财务数据数量: {len(out)}，报告期: {report_date}", flush=True)
                return out
            except Exception as e:
                print(f"akshare 报告期 {report_date} 失败: {e}", flush=True)
                continue

    print("财务数据刷新失败，本轮将跳过财务过滤", flush=True)
    if os.path.exists(FINANCIAL_FILE):
        return pd.read_csv(FINANCIAL_FILE, dtype={"code": str})
    return pd.DataFrame(columns=columns)


def refresh_float_share(force=False):
    global LAST_FLOAT_UPDATE
    if not force and os.path.exists(FLOAT_SHARE_FILE):
        if time.time() - os.path.getmtime(FLOAT_SHARE_FILE) < FLOAT_REFRESH_SEC:
            return pd.read_csv(FLOAT_SHARE_FILE, dtype={"code": str})

    print("刷新流通股本/换手率数据...", flush=True)
    rows = []
    try:
        # 东方财富快照，可一次获取流通市值、换手率
        headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"}
        for page in range(1, 15):
            url = (
                "https://push2.eastmoney.com/api/qt/clist/get"
                f"?pn={page}&pz=500&po=1&np=1&fltt=2&invt=2&fid=f3"
                "&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
                "&fields=f12,f8,f21,f117"
            )
            js = requests.get(url, headers=headers, timeout=10).json()
            data = js.get("data") or {}
            diff = data.get("diff") or []
            if isinstance(diff, dict):
                diff = list(diff.values())
            if not diff:
                break
            for item in diff:
                code = str(item.get("f12", "")).zfill(6)
                turnover = safe_float(item.get("f8"))
                float_mv = safe_float(item.get("f21"))
                total_mv = safe_float(item.get("f117"))
                # f21 流通市值 / 现价，约等于流通股本；仅用于估算
                rows.append({
                    "code": code,
                    "turnover": turnover,
                    "float_mv": float_mv,
                    "total_mv": total_mv,
                })
            time.sleep(0.05)

        out = pd.DataFrame(rows)
        out.to_csv(FLOAT_SHARE_FILE, index=False, encoding="utf-8-sig")
        LAST_FLOAT_UPDATE = time.time()
        print("流通信息数量:", len(out), flush=True)
        return out
    except Exception as e:
        print("流通股本刷新失败，换手率过滤跳过:", e, flush=True)
        if os.path.exists(FLOAT_SHARE_FILE):
            return pd.read_csv(FLOAT_SHARE_FILE, dtype={"code": str})
        return pd.DataFrame(columns=["code", "turnover", "float_mv", "total_mv"])


# ===================== 实时行情 =====================
def fetch_quotes_tencent(universe):
    out = {}
    try:
        symbols = []
        for code, _ in universe:
            prefix = "sh" if code.startswith(("6", "9")) else "sz"
            symbols.append(prefix + code)

        headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"}
        for i in range(0, len(symbols), 80):
            chunk = symbols[i:i + 80]
            url = "https://qt.gtimg.cn/q=" + ",".join(chunk)
            r = requests.get(url, headers=headers, timeout=10)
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
                    out[code] = {
                        "name": parts[1].strip(),
                        "price": price,
                        "open": float(parts[5]) or price,
                        "high": float(parts[33]) or price,
                        "low": float(parts[34]) or price,
                        "vol": float(parts[6]) * 100.0,
                        "turnover": safe_float(parts[38]),
                        "float_mv": safe_float(parts[44]) * 1e8 if len(parts) > 44 else np.nan,
                    }
                except Exception:
                    continue
            time.sleep(0.03)
    except Exception as e:
        print("腾讯实时行情失败:", e, flush=True)
    return out


def fetch_quotes_sina(universe):
    out = {}
    try:
        symbols = []
        for code, _ in universe:
            prefix = "sh" if code.startswith(("6", "9")) else "sz"
            symbols.append(prefix + code)
        headers = {"Referer": "https://finance.sina.com.cn"}
        for i in range(0, len(symbols), 80):
            chunk = symbols[i:i + 80]
            url = "https://hq.sinajs.cn/list=" + ",".join(chunk)
            r = requests.get(url, headers=headers, timeout=10)
            r.encoding = "gbk"
            for line in r.text.strip().split("\n"):
                if '="' not in line:
                    continue
                left, right = line.split('="', 1)
                symbol = left.split("_")[-1]
                code = symbol[-6:]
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
                        "vol": float(parts[8]),
                        "turnover": np.nan,
                        "float_mv": np.nan,
                    }
                except Exception:
                    continue
            time.sleep(0.03)
    except Exception as e:
        print("新浪实时行情失败:", e, flush=True)
    return out


def fetch_quotes_eastmoney(universe):
    out = {}
    try:
        wanted = {code for code, _ in universe}
        headers = {"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"}
        for page in range(1, 15):
            url = (
                "https://push2.eastmoney.com/api/qt/clist/get"
                f"?pn={page}&pz=500&po=1&np=1&fltt=2&invt=2&fid=f3"
                "&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
                "&fields=f12,f14,f2,f17,f15,f16,f5,f8,f21"
            )
            js = requests.get(url, headers=headers, timeout=10).json()
            data = js.get("data") or {}
            diff = data.get("diff") or []
            if isinstance(diff, dict):
                diff = list(diff.values())
            if not diff:
                break
            for item in diff:
                code = str(item.get("f12", "")).zfill(6)
                if code not in wanted:
                    continue
                try:
                    price = float(item.get("f2") or 0)
                    if price <= 0:
                        continue
                    out[code] = {
                        "name": str(item.get("f14") or "").strip(),
                        "price": price,
                        "open": float(item.get("f17") or price),
                        "high": float(item.get("f15") or price),
                        "low": float(item.get("f16") or price),
                        "vol": float(item.get("f5") or 0) * 100.0,
                        "turnover": safe_float(item.get("f8")),
                        "float_mv": safe_float(item.get("f21")),
                    }
                except Exception:
                    continue
            page += 1
            time.sleep(0.05)
    except Exception as e:
        print("东方财富实时行情失败:", e, flush=True)
    return out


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
            "date": today,
            "open": open_,
            "high": high,
            "low": low,
            "close": price,
            "volume": vol,
        }])], ignore_index=True)
    return df


# ===================== 指标计算 =====================
def tdx_sma(s: pd.Series, n: int, m: int, init_value=None):
    """通达信 SMA(X,N,M)：Y=(M*X+(N-M)*Y')/N。

    从第一根有效数据开始递推；首个有效值作为初值。若指定 init_value，
    则在首个有效值位置使用该初值参与递推。
    """
    x = pd.to_numeric(s, errors="coerce")
    out = pd.Series(np.nan, index=s.index, dtype=float)
    started = False
    y = 0.0
    for i, value in enumerate(x):
        if pd.isna(value) or not np.isfinite(value):
            continue
        if not started:
            y = float(value) if init_value is None else float(init_value)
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
    # 通达信 KDJ：未形成 9 日窗口的位置不参与 RSV 递推；
    # 最高价等于最低价时 RSV 按 0 处理。
    # 通达信 KDJ：前 8 根没有完整 9 日窗口，RSV 从第 9 根开始；
    # 9 日最高价等于最低价时按 0 处理，并将 RSV 限制在 0～100。
    rsv = pd.Series(np.nan, index=df.index, dtype=float)
    valid_range = high9.notna() & ((high9 - low9) > 0)
    rsv.loc[valid_range] = (
        (c - low9) / (high9 - low9) * 100
    ).loc[valid_range]
    rsv.loc[high9.notna() & (high9 == low9)] = 0.0
    rsv = rsv.clip(lower=0, upper=100)
    # 第 9 根 RSV 直接作为 K、D 初值；之后按 SMA(X,3,1) 递推。
    # tdx_sma 已把首个有效 RSV 作为初值，不再二次覆盖。
    k = tdx_sma(rsv, KDJ_M1, 1)
    d = tdx_sma(k, KDJ_M2, 1)
    j = 3 * k - 2 * d

    v5 = v.rolling(VOL_MA_SHORT, min_periods=VOL_MA_SHORT).mean()
    v20 = v.rolling(VOL_MA_LONG, min_periods=VOL_MA_LONG).mean()

    return {
        "c": c, "o": o, "h": h, "l": l, "v": v,
        "ma5": ma5, "ma10": ma10, "ma20": ma20, "ma30": ma30, "ma60": ma60,
        "k": k, "d": d, "j": j,
        "v5": v5, "v20": v20,
    }


def evaluate_conditions(df: pd.DataFrame, name: str, code: str,
                       financial_row=None, float_row=None,
                       turnover_override=None):
    """
    返回：
    condition_series：每根K线是否满足核心条件（不含FILTER）
    detail：最后一根K线各条件状态
    """
    if df is None or len(df) < 80:
        return None, {}

    ind = calc_indicators(df)
    c, o, h, l, v = (ind[x] for x in ("c", "o", "h", "l", "v"))
    ma5, ma10, ma20, ma30, ma60 = (ind[x] for x in ("ma5", "ma10", "ma20", "ma30", "ma60"))
    k, d, j, v5, v20 = (ind[x] for x in ("k", "d", "j", "v5", "v20"))

    # 非ST、非退市
    non_st = pd.Series(not is_st(name), index=df.index)

    # 闪崩与价格
    change = c / c.shift(1)
    min_change = change.rolling(FLASH_CRASH_DAYS, min_periods=FLASH_CRASH_DAYS).min()
    no_flash = (c > MIN_PRICE) & (v > 0) & (min_change >= FLASH_CRASH_LIMIT)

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
            equity = safe_float(financial_dict.get("equity"))
            bps = safe_float(financial_dict.get("bps"))
            debt = safe_float(financial_dict.get("debt_ratio"))

            # 通达信 FINANCE(34) 是每股净资产对应的净资产口径。
            # 若数据源只有每股净资产，则用 BPS>0 作为净资产为正的等价判断。
            equity_positive = equity > 0 or (pd.isna(equity) and bps > 0)
            financial_ok = (
                profit > 0
                and equity_positive
                and (pd.isna(debt) or debt < 80)
            )
        else:
            # 取不到该股票财务数据时放行；如需严格剔除，可改为 False
            financial_ok = True
    else:
        financial_ok = True

    # 趋势
    trend = (
        (ma20 > ma30)
        & (ma30 > ma60)
        & (ma20 > ma20.shift(1))
        & (ma30 > ma30.shift(1))
    )

    # 多头
    bull = (
        (ma5 >= ma10 * 0.995)
        & (ma10 >= ma20 * 0.995)
        & (ma20 > ma30)
    )

    # 紧凑
    ma_max = pd.concat([ma5, ma10, ma20], axis=1).max(axis=1)
    ma_min = pd.concat([ma5, ma10, ma20], axis=1).min(axis=1)
    compact = ma_max / ma_min < 1.05

    # 发散
    divergence = (
        (c > ma5)
        & (ma5 > ma5.shift(1))
        & (ma10 > ma10.shift(1))
        & (compact | (ma5 > ma10))
    )

    # 近8日回踩
    pullback_20 = (l <= ma20 * (1 + (PULLBACK_HIGH - 1))) & (l >= ma20 * PULLBACK_LOW)
    pullback_30 = (l <= ma30 * (1 + (PULLBACK_HIGH - 1))) & (l >= ma30 * PULLBACK_LOW)
    pullback = (pullback_20 | pullback_30).rolling(PULLBACK_DAYS, min_periods=1).max().fillna(0).astype(bool)

    # 企稳
    stabilize = (
        (c > o)
        & (c / c.shift(1) > 1.015)
        & (c > ma5)
        & (c > ma10)
        & (c > ma20)
    )

    # 乖离 0～10%
    bias = (c - ma20) / ma20
    bias_ok = (bias < 0.10) & (bias > 0)

    # 量能
    volume_ok = (
        (v > v5 * VOL_LOW_RATIO)
        & (v < v20 * VOL_HIGH_RATIO)
        & (v / v.shift(1) > VOL_RISE_RATIO)
    )

    # 换手率
    if ENABLE_TURNOVER_FILTER:
        if turnover_override is not None and not pd.isna(turnover_override):
            turnover_series = pd.Series(turnover_override, index=df.index)
        elif float_row is not None:
            float_dict = float_row if isinstance(float_row, dict) else None
            if float_dict is None:
                try:
                    float_dict = float_row.to_dict()
                except Exception:
                    float_dict = {}
            # 优先使用行情/快照换手率；没有时用流通市值反推流通股本
            turnover = safe_float(float_dict.get("turnover"))
            float_mv = safe_float(float_dict.get("float_mv"))
            if not pd.isna(turnover) and turnover > 0:
                # 当日换手率只作用于最后一根，历史K线不套用当天快照
                turnover_series = pd.Series(np.nan, index=df.index)
                turnover_series.iloc[-1] = turnover
            elif not pd.isna(float_mv) and float_mv > 0:
                float_share = float_mv / c.iloc[-1]
                turnover_series = v / float_share * 100
            else:
                # 无流通股本时不阻断；建议补充换手率数据
                turnover_series = pd.Series(np.nan, index=df.index)
        else:
            turnover_series = pd.Series(np.nan, index=df.index)
        # 换手率缺失时放行；有值时才执行 <8 过滤，避免 NaN 直接否决
        turnover_ok = turnover_series.isna() | (turnover_series < 8)
    else:
        turnover_ok = pd.Series(True, index=df.index)

    # KDJ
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

    # 统计最后一根K线未满足条件，便于日志查看
    last_i = len(df) - 1
    checks = {
        "非ST": bool(non_st.iloc[last_i]),
        "无闪崩/价格": bool(no_flash.iloc[last_i]),
        "财务": bool(financial_ok),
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
        "turnover": safe_float(turnover_series.iloc[-1]) if ENABLE_TURNOVER_FILTER else np.nan,
        "checks": checks,
        "missing": [name for name, ok in checks.items() if not ok],
    }
    return condition, detail


def apply_filter(condition: pd.Series, cooldown=SIGNAL_COOLDOWN_BARS):
    """复刻 FILTER(条件,10) 的常用行为：触发后 cooldown 根K线内不再输出。"""
    out = pd.Series(False, index=condition.index)
    last = -10**9
    for i in range(len(condition)):
        if bool(condition.iloc[i]) and i - last >= cooldown:
            out.iloc[i] = True
            last = i
    return out


def detect_signal(df, code, name, financial_row=None, float_row=None,
                 turnover_override=None, force=None):
    if force in ("买", "候选"):
        last_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
        price = float(df["close"].iloc[-1])
        return force, last_date, price, {
            "checks": {},
            "missing": [],
            "close": price,
            "ma20": np.nan,
            "k": np.nan,
            "d": np.nan,
            "j": np.nan,
            "turnover": np.nan,
            "bias": np.nan,
        }

    condition, detail = evaluate_conditions(
        df, name, code, financial_row, float_row, turnover_override
    )
    if condition is None:
        return None

    filtered = apply_filter(condition)
    if not bool(filtered.iloc[-1]):
        return None

    last_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
    return "买", last_date, detail["close"], detail


# ===================== 提醒 =====================
def send_dingtalk(msg):
    """发送钉钉文本消息。

    支持两种地址：
    1. 自定义机器人：https://oapi.dingtalk.com/robot/send?access_token=...
    2. 兼容 GitHub 中已有 PUSH_URL 的推送接口。
    """
    if not WEBHOOK or "替换为你的access_token" in WEBHOOK:
        print("未配置钉钉 PUSH_URL/WEBHOOK，跳过钉钉推送", flush=True)
        return

    try:
        headers = {"Content-Type": "application/json; charset=utf-8"}
        if PUSH_TYPE in ("dingtalk", "dd", "oapi") or "oapi.dingtalk.com" in WEBHOOK:
            payload = {"msgtype": "text", "text": {"content": msg}}
        else:
            # 兼容你现有 GitHub 程序的通用推送地址。
            payload = {"type": "dingtalk", "title": STRATEGY_TAG, "content": msg, "text": msg}

        resp = requests.post(WEBHOOK, headers=headers, json=payload, timeout=10)
        try:
            result = resp.json()
        except Exception:
            result = {"status_code": resp.status_code, "text": resp.text[:300]}

        # 钉钉成功返回 errcode=0；其他接口按 HTTP 状态判断。
        if resp.status_code != 200 or (isinstance(result, dict) and result.get("errcode", 0) not in (0, None)):
            print(f"钉钉发送失败：HTTP {resp.status_code}，返回 {result}", flush=True)
        else:
            print("钉钉消息已发送", flush=True)
    except Exception as e:
        print("钉钉发送失败:", e, flush=True)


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
        if not pd.isna(detail.get("ma20")):
            lines.append(
                f"MA5/10/20/30/60："
                f"{detail['ma5']:.2f}/{detail['ma10']:.2f}/"
                f"{detail['ma20']:.2f}/{detail['ma30']:.2f}/{detail['ma60']:.2f}"
            )
        if not pd.isna(detail.get("k")):
            lines.append(
                f"KDJ：K={detail['k']:.1f} D={detail['d']:.1f} J={detail['j']:.1f}"
            )
        if not pd.isna(detail.get("bias")):
            lines.append(f"MA20乖离：{detail['bias']:.2f}%")
        if not pd.isna(detail.get("turnover")):
            lines.append(f"换手率：{detail['turnover']:.2f}%")
        if detail.get("missing"):
            lines.append("未满足：" + "、".join(detail["missing"]))

    return title, "\n".join(lines)


def write_formal_log(code, name, trigger_date, price, detail):
    header = (
        "触发时间 | 策略 | 代码 | 名称 | 信号 | 信号日期 | 价格 | "
        "MA5 | MA10 | MA20 | MA30 | MA60 | K | D | J | 乖离% | 换手% | 未满足条件\n"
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
        ",".join(detail.get("missing", [])),
    ])
    log_line(SIGNAL_LOG, row)


def write_candidate_log(code, name, trigger_date, price, detail):
    header = "时间 | 策略 | 代码 | 名称 | 日期 | 价格 | 未满足/状态\n"
    if not os.path.exists(CANDIDATE_LOG) or os.path.getsize(CANDIDATE_LOG) == 0:
        log_line(CANDIDATE_LOG, header.rstrip())
    log_line(
        CANDIDATE_LOG,
        f"{now_text()} | {STRATEGY_TAG} | {code} | {name} | {trigger_date} | {price:.2f} | "
        + ",".join(detail.get("missing", []))
    )


# ===================== 主流程 =====================
def normalize_quotes(quotes):
    """统一行情格式：必须是 {code: quote_dict}，避免 DataFrame 等对象被误当字典。"""
    if isinstance(quotes, dict):
        out = {}
        for code, q in quotes.items():
            if isinstance(q, dict) and q.get("price", 0):
                out[str(code).zfill(6)] = q
        return out
    if isinstance(quotes, pd.DataFrame) and not quotes.empty:
        out = {}
        for row in quotes.to_dict("records"):
            code = str(row.get("code", "")).zfill(6)
            if code and row.get("price", 0):
                out[code] = row
        return out
    return {}


def records_to_map(df, code_col="code"):
    """把财务/流通 DataFrame 转成 {code: dict}，兼容后续按字段名 .get()。"""
    if df is None or not isinstance(df, pd.DataFrame) or df.empty or code_col not in df.columns:
        return {}
    out = {}
    for row in df.to_dict("records"):
        code = str(row.get(code_col, "")).zfill(6)
        if code and code != "000000":
            out[code] = row
    return out


def fetch_online_daily(code, tail=260):
    """没有通达信 .day 文件时，用东方财富前复权日线兜底。"""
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
    try:
        r = requests.get(url, params=params, timeout=12, headers={
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://quote.eastmoney.com/",
        })
        data = r.json()
        klines = ((data or {}).get("data") or {}).get("klines") or []
        if not klines:
            return None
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
        if len(rows) < 80:
            return None
        return pd.DataFrame(
            rows, columns=["date", "open", "high", "low", "close", "volume"]
        ).reset_index(drop=True)
    except Exception:
        return None


def _seen_key(item):
    """统一成 代码|日期；买入、候选等信号共享同一只股票当天的去重键。"""
    if isinstance(item, (list, tuple)):
        values = [str(x) for x in item]
        if len(values) >= 3:
            # 旧格式：代码|信号类型|日期
            if len(values) == 3 and values[1] in {"买", "候选"}:
                return f"{values[0]}|{values[2]}"
            return "|".join(values)
        if len(values) == 2:
            return "|".join(values)
    text = str(item)
    parts = text.split("|")
    if len(parts) == 3 and parts[1] in {"买", "候选"}:
        return f"{parts[0]}|{parts[2]}"
    return text


def load_seen():
    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return {_seen_key(x) for x in data}
        if isinstance(data, dict):
            keys = data.get("sent") or data.get("keys") or []
            return {_seen_key(x) for x in keys}
        return set()
    except Exception:
        return set()


def save_seen():
    try:
        # 只保留近 30 天记录；同一股票当天无论买入还是候选都只保留一个键。
        today = datetime.now().date()
        kept = set()
        for raw_key in SENT_FORMAL | SENT_CANDIDATE:
            key = _seen_key(raw_key)
            parts = key.split("|")
            if len(parts) >= 2:
                try:
                    signal_date = datetime.strptime(parts[-1], "%Y-%m-%d").date()
                    if (today - signal_date).days <= 30:
                        kept.add(key)
                except ValueError:
                    kept.add(key)
            else:
                kept.add(key)
        with open(SEEN_FILE, "w", encoding="utf-8") as f:
            json.dump(sorted(kept), f, ensure_ascii=False, indent=2)
    except Exception as e:
        print("去重状态保存失败:", e, flush=True)


def get_quotes(universe):
    print("使用腾讯实时行情...", flush=True)
    quotes = normalize_quotes(fetch_quotes_tencent(universe))
    if quotes:
        print(f"腾讯获取 {len(quotes)} 只", flush=True)
        return quotes, "腾讯"

    print("腾讯失败，切换新浪...", flush=True)
    quotes = normalize_quotes(fetch_quotes_sina(universe))
    if quotes:
        print(f"新浪获取 {len(quotes)} 只", flush=True)
        return quotes, "新浪"

    print("新浪失败，切换东方财富...", flush=True)
    quotes = normalize_quotes(fetch_quotes_eastmoney(universe))
    if quotes:
        print(f"东财获取 {len(quotes)} 只", flush=True)
        return quotes, "东财"

    print("所有实时源失败，使用本地日线", flush=True)
    return {}, "本地"


def main():
    global SENT_FORMAL, SENT_CANDIDATE
    SENT_FORMAL = load_seen()
    # 买入和候选共用同一去重集合；保留旧候选键，避免历史记录失效。
    SENT_CANDIDATE = set(SENT_FORMAL)

    if TDX_DIR and os.path.isdir(TDX_DIR):
        ensure_local_data(force_check=True, reason="启动")
    else:
        print(f"未配置通达信目录（TDX_DIR={TDX_DIR or '空'}），使用在线日线兜底", flush=True)

    print("加载股票列表...", flush=True)
    universe = build_universe(force=False)
    if not universe:
        raise SystemExit("股票列表为空，请检查 TDX_DIR、网络或在线数据源")

    # 行情接口也会返回名称；若股票池名称仍是代码，用实时行情补齐。
    quotes_for_names, _ = get_quotes(universe)
    name_updated = 0
    for i, (code, name) in enumerate(universe):
        quote_name = (quotes_for_names.get(code) or {}).get("name")
        if quote_name and quote_name != code and (not name or name == code):
            universe[i] = (code, quote_name)
            name_updated += 1
    if name_updated:
        print(f"实时行情补齐股票名称: {name_updated} 只", flush=True)

    if ENABLE_FINANCIAL_FILTER:
        financial_df = refresh_financial(universe=universe)
    else:
        financial_df = pd.DataFrame(columns=["code"])
    if ENABLE_TURNOVER_FILTER:
        float_df = refresh_float_share()
    else:
        float_df = pd.DataFrame(columns=["code"])
    financial_map = records_to_map(financial_df)
    float_map = records_to_map(float_df)

    last_financial_refresh = time.time()
    last_float_refresh = time.time()

    while True:
        try:
            now = datetime.now()

            # 收盘后自动更新本地日线和股票池；云端无本地目录时跳过。
            if TDX_DIR and os.path.isdir(TDX_DIR) and now.weekday() < 5 and now.time() >= dtime(15, 10):
                today = now.strftime("%Y-%m-%d")
                if LAST_DATA_UPDATE_DATE != today:
                    print("收盘后检查日线更新...", flush=True)
                    if ensure_local_data(force_check=True, reason="收盘后"):
                        universe = build_universe(force=True)
                        print("更新后股票数:", len(universe), flush=True)

            # 定时刷新财务和流通信息；云端关闭过滤时不请求。
            if ENABLE_FINANCIAL_FILTER and time.time() - last_financial_refresh > FINANCIAL_REFRESH_SEC:
                financial_df = refresh_financial(force=True, universe=universe)
                financial_map = records_to_map(financial_df)
                last_financial_refresh = time.time()

            if ENABLE_TURNOVER_FILTER and time.time() - last_float_refresh > FLOAT_REFRESH_SEC:
                float_df = refresh_float_share(force=True)
                float_map = records_to_map(float_df)
                last_float_refresh = time.time()

            # 测试模式直接放行；正式模式下才等待交易时段
            if not FORCE_TRADING_TIME and not is_trading_time():
                print(f"[{now:%H:%M:%S}] 非交易时间，等待中...", flush=True)
                time.sleep(60)
                continue

            if FORCE_TRADING_TIME and USE_LOCAL_DATA_IN_TEST:
                quotes, source = {}, "本地日线测试"
                print(f"[{now:%H:%M:%S}] 测试模式：使用本地日线扫描 {len(universe)} 只", flush=True)
            else:
                quotes, source = get_quotes(universe)
                print(f"[{now:%H:%M:%S}] 使用{source}行情，扫描 {len(universe)} 只", flush=True)

            # 测试模式按盘中逻辑处理，不进入收盘确认模式
            confirm_mode = False if FORCE_TRADING_TIME else is_after_close_confirm_time()
            scanned = 0
            candidate_count = 0
            formal_count = 0

            for code, name in universe:
                market = "sh" if code.startswith(("6", "9")) else "sz"
                path = os.path.join(
                    tdx_lday_dir(market), f"{market}{code}.day"
                )
                if not os.path.exists(path):
                    candidates = glob.glob(os.path.join(tdx_lday_dir(market), f"*{code}.day"))
                    path = candidates[0] if candidates else path
                df = read_tdx_day(path, tail=260)
                if df is None or not is_recent(df, 45):
                    df = fetch_online_daily(code, tail=260)
                if df is None or not is_recent(df, 45):
                    continue

                if FORCE_TEST == "匹配" and TEST_CODES and code not in TEST_CODES:
                    continue

                q = quotes.get(code) if isinstance(quotes, dict) else None
                if q is not None and not isinstance(q, dict):
                    q = None
                if q and q.get("name") and (not name or name == code):
                    name = str(q["name"]).strip()
                df = merge_today(df, q)
                if df is None or len(df) < 80:
                    continue

                financial_row = financial_map.get(code)
                float_row = float_map.get(code)
                turnover_override = (q or {}).get("turnover")

                # 强制测试
                if FORCE_TEST in ("买", "候选"):
                    sig, trigger_date, price, detail = detect_signal(
                        df, code, name, financial_row, float_row, force=FORCE_TEST
                    )
                elif FORCE_TEST == "匹配":
                    condition, detail = evaluate_conditions(
                        df, name, code, financial_row, float_row,
                        turnover_override=(q or {}).get("turnover")
                    )
                    if condition is None:
                        continue
                    trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
                    price = float(df["close"].iloc[-1])
                    sig = "买" if bool(condition.iloc[-1]) else None
                    print(
                        f"[匹配测试] {code} {name} {trigger_date} "
                        f"现价/收盘 {price:.2f}，未满足："
                        f"{','.join(detail.get('missing', [])) or '无'}；"
                        f"K={detail['k']:.2f} D={detail['d']:.2f} J={detail['j']:.2f}，"
                        f"量={detail['v']:.0f}/5日均={detail['v5']:.0f}/"
                        f"20日均={detail['v20']:.0f}",
                        flush=True
                    )
                else:
                    # 先计算完整条件，用于盘中候选观察
                    condition, detail = evaluate_conditions(
                        df, name, code, financial_row, float_row,
                        turnover_override=turnover_override
                    )
                    if condition is None:
                        continue

                    filtered = apply_filter(condition)
                    if bool(filtered.iloc[-1]):
                        sig = "买"
                        trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
                        price = float(df["close"].iloc[-1])
                    else:
                        # 盘中候选：仅差最后一项，或大部分条件满足。
                        # 这里采用“核心条件全部满足，但FILTER冷却未解除”不重复提醒。
                        core_names = [
                            "趋势", "多头", "发散/紧凑", "回踩", "企稳",
                            "乖离", "量能", "KDJ"
                        ]
                        core_ok = all(detail["checks"].get(x, False) for x in core_names)
                        if core_ok and not confirm_mode:
                            sig = "候选"
                            trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
                            price = float(df["close"].iloc[-1])
                        else:
                            sig = None

                # 匹配测试中，未通过的股票也要计入本次扫描数量。
                if FORCE_TEST == "匹配":
                    scanned += 1
                    if sig:
                        today = trigger_date or now.strftime("%Y-%m-%d")
                        # 同一股票同一天，买入/候选只允许提醒一次。
                        key = f"{code}|{today}"
                        if key not in SENT_FORMAL:
                            title, msg = signal_message(
                                code, name, sig, trigger_date, price, detail
                            )
                            print(msg, flush=True)
                            if sig == "买":
                                write_formal_log(code, name, trigger_date, price, detail)
                            else:
                                write_candidate_log(code, name, trigger_date, price, detail)
                            popup_and_sound(title, msg)
                            send_dingtalk(msg)
                            SENT_FORMAL.add(key)
                            save_seen()
                            if sig == "买":
                                formal_count += 1
                            else:
                                candidate_count += 1
                    continue

                if not sig:
                    continue

                today = trigger_date or now.strftime("%Y-%m-%d")
                # 买入和候选共用：代码 + 日期。任意一个信号先触发，当天不再重复推送。
                key = f"{code}|{today}"
                if key in SENT_FORMAL:
                    continue

                title, msg = signal_message(
                    code, name, sig, trigger_date, price, detail
                )
                print(msg, flush=True)
                if sig == "买":
                    write_formal_log(code, name, trigger_date, price, detail)
                    if ENABLE_CLOSE_CONFIRM_ALERT or not confirm_mode:
                        popup_and_sound(title, msg)
                    formal_count += 1
                else:
                    write_candidate_log(code, name, trigger_date, price, detail)
                    if ENABLE_INTRADAY_CANDIDATE_ALERT:
                        popup_and_sound(title, msg)
                    candidate_count += 1

                send_dingtalk(msg)
                SENT_FORMAL.add(key)
                SENT_CANDIDATE.add(key)
                save_seen()

                scanned += 1
                if scanned % 300 == 0:
                    print(
                        f"已扫描 {scanned}/{len(universe)}，"
                        f"正式 {formal_count}，候选 {candidate_count}",
                        flush=True
                    )

            print(
                f"扫描完成：正式信号 {formal_count}，候选 {candidate_count}",
                flush=True
            )
            if SCAN_ONCE:
                break
            print(f"等待 {SCAN_INTERVAL_SEC} 秒", flush=True)
            time.sleep(SCAN_INTERVAL_SEC)

        except KeyboardInterrupt:
            print("程序已手动停止", flush=True)
            break
        except Exception as e:
            print("运行异常:", repr(e), flush=True)
            traceback.print_exc()
            time.sleep(10)


if __name__ == "__main__":
    main()
