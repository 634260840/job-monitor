# -*- coding: utf-8 -*-
"""
小韩 MA 买入信号监控

策略说明：
1. 只扫描当前在市、非 ST 的主板股票。
2. 优先使用通达信本地日线；若本地数据缺失，可选择在线日 K 兜底。
3. 用实时行情校验最新价、名称、换手率和停牌状态。
4. 信号写入 signals.csv、seen.json、scan_cache.json、meta_cache.json。
5. 推送钉钉机器人。

环境变量：
PUSH_URL、PUSH_SECRET：钉钉机器人
TDX_RELEASE_URL、TDX_SHA256：通达信日线压缩包
FORCE_RUN、ONLY_CODES：手动调试
ALLOW_ONLINE_QUOTES：是否允许在线行情兜底
QUICK_SCAN_SECONDS、QUICK_LOCAL_BUDGET_SEC：扫描时间预算
MAX_FINAL_CANDIDATES、MAX_DAY_LAG：候选数量与数据新鲜度
"""

import csv
import hashlib
import json
import os
import re
import shutil
import sys
import time
import zipfile
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse, parse_qs

import requests

# =========================
# 基础配置
# =========================

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
TDX_DIR = DATA_DIR / "tdx"
CACHE_DIR = DATA_DIR / "cache"

SIGNALS_CSV = DATA_DIR / "signals.csv"
SEEN_JSON = DATA_DIR / "seen.json"
SCAN_CACHE_JSON = DATA_DIR / "scan_cache.json"
META_CACHE_JSON = DATA_DIR / "meta_cache.json"
UNIVERSE_JSON = DATA_DIR / "universe.json"

DATA_DIR.mkdir(parents=True, exist_ok=True)
TDX_DIR.mkdir(parents=True, exist_ok=True)
CACHE_DIR.mkdir(parents=True, exist_ok=True)

PUSH_URL = os.getenv("PUSH_URL", "").strip()
PUSH_SECRET = os.getenv("PUSH_SECRET", "").strip()

FORCE_RUN = os.getenv("FORCE_RUN", "false").lower() in {"1", "true", "yes", "on"}
ONLY_CODES = [
    x.strip()
    for x in os.getenv("ONLY_CODES", "").replace("，", ",").split(",")
    if x.strip()
]

ALLOW_ONLINE_QUOTES = os.getenv(
    "ALLOW_ONLINE_QUOTES", "true"
).lower() in {"1", "true", "yes", "on"}

QUICK_SCAN_SECONDS = int(os.getenv("QUICK_SCAN_SECONDS", "240"))
QUICK_LOCAL_BUDGET_SEC = int(os.getenv("QUICK_LOCAL_BUDGET_SEC", "150"))
MAX_FINAL_CANDIDATES = int(os.getenv("MAX_FINAL_CANDIDATES", "150"))
MAX_DAY_LAG = int(os.getenv("MAX_DAY_LAG", "5"))

MIN_PRICE = float(os.getenv("MIN_PRICE", "2.0"))
FLASH_CRASH_DAYS = int(os.getenv("FLASH_CRASH_DAYS", "15"))
FLASH_CRASH_LIMIT = float(os.getenv("FLASH_CRASH_LIMIT", "0.92"))
PULLBACK_DAYS = int(os.getenv("PULLBACK_DAYS", "8"))
PULLBACK_LOW = float(os.getenv("PULLBACK_LOW", "0.95"))
PULLBACK_HIGH = float(os.getenv("PULLBACK_HIGH", "1.03"))

VOL_MA_SHORT = int(os.getenv("VOL_MA_SHORT", "5"))
VOL_MA_LONG = int(os.getenv("VOL_MA_LONG", "20"))
VOL_LOW_RATIO = float(os.getenv("VOL_LOW_RATIO", "0.9"))
VOL_HIGH_RATIO = float(os.getenv("VOL_HIGH_RATIO", "2.2"))
VOL_RISE_RATIO = float(os.getenv("VOL_RISE_RATIO", "1.10"))

KDJ_N = int(os.getenv("KDJ_N", "9"))
KDJ_M1 = int(os.getenv("KDJ_M1", "3"))
KDJ_M2 = int(os.getenv("KDJ_M2", "3"))
KDJ_K_MIN = float(os.getenv("KDJ_K_MIN", "45"))
KDJ_K_MAX = float(os.getenv("KDJ_K_MAX", "75"))

MAX_BIAS_MA20 = float(os.getenv("MAX_BIAS_MA20", "0.055"))
MIN_BIAS_MA20 = float(os.getenv("MIN_BIAS_MA20", "-0.025"))
MAX_5D_GAIN = float(os.getenv("MAX_5D_GAIN", "0.18"))
MAX_10D_GAIN = float(os.getenv("MAX_10D_GAIN", "0.25"))
SIGNAL_COOLDOWN_BARS = int(os.getenv("SIGNAL_COOLDOWN_BARS", "10"))
MAX_TURNOVER = float(os.getenv("MAX_TURNOVER", "15"))

TDX_RELEASE_URL = os.getenv(
    "TDX_RELEASE_URL",
    "https://github.com/634260840/job-monitor/releases/download/tdx-data/hsjday.zip",
).strip()
TDX_SHA256 = os.getenv(
    "TDX_SHA256",
    "cc5cc66e08ee1617aa1011288199f7b98fef8ea13cd0ab74131b84b5b89fa90c",
).strip().lower()

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 Chrome/120.0 Safari/537.36",
    "Referer": "https://quote.eastmoney.com/",
}


# =========================
# 通用工具
# =========================

def now_cn():
    return datetime.now()


def safe_float(value, default=None):
    if value is None:
        return default
    if isinstance(value, (int, float)):
        if value != value:
            return default
        return float(value)
    text = str(value).strip()
    if text in {"", "-", "--", "None", "null", "NaN"}:
        return default
    try:
        return float(text.replace(",", "").replace("%", ""))
    except ValueError:
        return default


def normalize_code(code):
    text = str(code or "").strip()
    text = re.sub(r"\D", "", text)
    return text[-6:] if len(text) >= 6 else text


def market_prefix(code):
    if code.startswith(("60", "68", "90")):
        return "sh"
    if code.startswith(("00", "30", "20")):
        return "sz"
    if code.startswith(("4", "8", "92")):
        return "bj"
    return "sh" if code.startswith("6") else "sz"


def sina_symbol(code):
    return f"{market_prefix(code)}{code}"


def tencent_symbol(code):
    return f"{market_prefix(code)}{code}"


def load_json(path, default):
    if not path.exists():
        return default
    try:
        with path.open("r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as exc:
        print(f"[WARN] 读取 JSON 失败 {path.name}: {exc}")
        return default


def save_json(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    with tmp.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    tmp.replace(path)


def append_signal(row):
    fieldnames = [
        "scan_time", "signal_date", "code", "name", "price",
        "change_pct", "turnover", "industry", "company_type",
        "controller", "ma20", "ma30", "ma60", "kdj_k",
        "volume_ratio", "reason", "source",
    ]
    exists = SIGNALS_CSV.exists()
    with SIGNALS_CSV.open("a", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not exists:
            writer.writeheader()
        writer.writerow({k: row.get(k, "") for k in fieldnames})


def signal_key(code, signal_date):
    return f"{code}|{signal_date}"


def normalize_date(value):
    if isinstance(value, datetime):
        return value.date().isoformat()
    text = str(value or "").strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    if len(text) >= 10:
        return text[:10]
    return text


# =========================
# 通达信日线
# =========================

def tdx_day_path(code):
    prefix = market_prefix(code)
    return TDX_DIR / "vipdoc" / prefix / "lday" / f"{prefix}{code}.day"


def parse_tdx_day(path):
    """
    通达信 .day：每条 32 字节。
    日期 YYYYMMDD，开高低收为分，成交量为股，成交额为元。
    """
    if not path.exists() or path.stat().st_size < 32:
        return []

    records = []
    try:
        raw = path.read_bytes()
        for i in range(0, len(raw) - 31, 32):
            chunk = raw[i:i + 32]
            date_int = int.from_bytes(chunk[0:4], "little")
            open_p = int.from_bytes(chunk[4:8], "little") / 100.0
            high_p = int.from_bytes(chunk[8:12], "little") / 100.0
            low_p = int.from_bytes(chunk[12:16], "little") / 100.0
            close_p = int.from_bytes(chunk[16:20], "little") / 100.0
            amount = float.from_bytes(chunk[20:24], "little")
            volume = int.from_bytes(chunk[24:28], "little")

            if date_int < 19900101 or date_int > 21000101:
                continue
            if close_p <= 0 or high_p <= 0 or low_p <= 0:
                continue

            y, m, d = date_int // 10000, (date_int // 100) % 100, date_int % 100
            try:
                date = datetime(y, m, d).date()
            except ValueError:
                continue

            records.append({
                "date": date,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": float(volume),
                "amount": amount,
            })
    except Exception as exc:
        print(f"[WARN] 解析通达信文件失败 {path.name}: {exc}")
        return []

    records.sort(key=lambda x: x["date"])
    return records


def download_tdx_data():
    """下载并校验 hsjday.zip；已存在且校验通过时跳过。"""
    marker = TDX_DIR / ".ready"
    if marker.exists() and any(tdx_day_path(c).exists() for c in ["600000", "000001"]):
        print("[INFO] 通达信数据已存在，跳过下载")
        return True

    url = TDX_RELEASE_URL
    if not url:
        print("[WARN] 未配置 TDX_RELEASE_URL")
        return False

    print(f"[INFO] 下载通达信日线：{url}")
    tmp_zip = CACHE_DIR / "hsjday.zip"
    tmp_zip.parent.mkdir(parents=True, exist_ok=True)

    try:
        with requests.get(url, headers=HEADERS, stream=True, timeout=(15, 120)) as resp:
            resp.raise_for_status()
            with tmp_zip.open("wb") as f:
                for chunk in resp.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)

        digest = hashlib.sha256(tmp_zip.read_bytes()).hexdigest()
        if TDX_SHA256 and digest.lower() != TDX_SHA256:
            print(f"[ERROR] SHA256 不匹配：{digest}")
            return False

        with zipfile.ZipFile(tmp_zip) as zf:
            zf.extractall(TDX_DIR)

        marker.write_text(datetime.now().isoformat(timespec="seconds"), encoding="utf-8")
        print("[INFO] 通达信数据解压完成")
        return True
    except Exception as exc:
        print(f"[ERROR] 通达信数据下载/解压失败：{exc}")
        return False


# =========================
# 当前在市股票池
# =========================

def fetch_universe_eastmoney():
    """
    东财 clist：沪市主板 m:1 t:2，深市主板 m:0 t:6。
    f2 最新价、f8 换手率、f12 代码、f14 名称、f15 最高、f16 最低、f17 开盘、f18 昨收。
    """
    result = {}
    fs_list = ["m:1+t:2", "m:0+t:6"]
    fields = "f2,f8,f12,f14,f15,f16,f17,f18,f20,f100,f102,f103"

    for fs in fs_list:
        for page in range(1, 80):
            params = {
                "pn": page,
                "pz": 5000,
                "po": 1,
                "np": 1,
                "fltt": 2,
                "invt": 2,
                "fid": "f12",
                "fs": fs,
                "fields": fields,
                "ut": "bd1d9ddb04089700cf9c27f6f7426281",
            }
            try:
                resp = requests.get(
                    "https://push2.eastmoney.com/api/qt/clist/get",
                    params=params,
                    headers=HEADERS,
                    timeout=15,
                )
                resp.raise_for_status()
                data = resp.json()
                diff = (data.get("data") or {}).get("diff") or []
            except Exception as exc:
                print(f"[WARN] 东财股票池第 {page} 页失败：{exc}")
                break

            if not diff:
                break

            for item in diff:
                code = normalize_code(item.get("f12"))
                name = str(item.get("f14") or "").strip()
                if not code or not name:
                    continue

                price = safe_float(item.get("f2"))
                turnover = safe_float(item.get("f8"))
                result[code] = {
                    "code": code,
                    "name": name,
                    "price": price,
                    "turnover": turnover,
                    "high": safe_float(item.get("f15")),
                    "low": safe_float(item.get("f16")),
                    "open": safe_float(item.get("f17")),
                    "prev_close": safe_float(item.get("f18")),
                    "industry": str(item.get("f100") or "").strip(),
                    "company_type": str(item.get("f102") or "").strip(),
                    "controller": str(item.get("f103") or "").strip(),
                    "source": "eastmoney",
                }

            if len(diff) < 5000:
                break
            time.sleep(0.15)

    return result


def is_risk_name(name):
    text = str(name or "")
    return any(x in text.upper() for x in ["ST", "*ST", "退", "PT"])


def universe_codes(universe, include_risk=False):
    codes = []
    for code, info in universe.items():
        if not re.fullmatch(r"[036]\d{5}", code):
            continue
        if not include_risk and is_risk_name(info.get("name")):
            continue
        codes.append(code)
    return sorted(codes)


def load_universe():
    """优先使用当日缓存；失败时在线拉取。"""
    today = now_cn().date().isoformat()
    cached = load_json(UNIVERSE_JSON, {})
    if cached.get("date") == today and cached.get("stocks"):
        print(f"[INFO] 使用本地股票池缓存：{len(cached['stocks'])} 只")
        return cached["stocks"]

    if ONLY_CODES:
        universe = {}
        for code in ONLY_CODES:
            universe[code] = {
                "code": code,
                "name": "",
                "price": None,
                "turnover": None,
                "industry": "",
                "company_type": "",
                "controller": "",
                "source": "only_codes",
            }
    else:
        print("[INFO] 获取东方财富当前在市股票池")
        universe = fetch_universe_eastmoney()

    if not universe and ALLOW_ONLINE_QUOTES:
        print("[WARN] 东财股票池为空，将尝试通过行情接口识别代码")
        universe = {}

    if universe:
        save_json(UNIVERSE_JSON, {
            "date": today,
            "updated_at": now_cn().isoformat(timespec="seconds"),
            "stocks": universe,
        })
    return universe


# =========================
# 实时行情
# =========================

def fetch_tencent_quotes(codes):
    """腾讯批量行情。字段索引：1名称、3现价、4昨收、5今开、33最高、34最低、38换手率。"""
    result = {}
    if not codes:
        return result

    batch_size = 60
    for i in range(0, len(codes), batch_size):
        batch = codes[i:i + batch_size]
        symbols = ",".join(tencent_symbol(c) for c in batch)
        try:
            resp = requests.get(
                f"https://qt.gtimg.cn/q={symbols}",
                headers=HEADERS,
                timeout=12,
            )
            resp.encoding = "gbk"
            text = resp.text
        except Exception as exc:
            print(f"[WARN] 腾讯行情失败：{exc}")
            continue

        for line in text.splitlines():
            match = re.search(r'v_([a-z]{2}\d{6})="([^"]*)"', line)
            if not match:
                continue
            symbol = match.group(1)
            code = symbol[2:]
            fields = match.group(2).split("~")
            if len(fields) < 39:
                continue

            result[code] = {
                "name": fields[1],
                "price": safe_float(fields[3]),
                "prev_close": safe_float(fields[4]),
                "open": safe_float(fields[5]),
                "high": safe_float(fields[33]),
                "low": safe_float(fields[34]),
                "turnover": safe_float(fields[38]),
                "quote_time": fields[30] if len(fields) > 30 else "",
                "source": "tencent",
            }
        time.sleep(0.12)

    return result


def fetch_sina_quote(code):
    try:
        resp = requests.get(
            f"https://hq.sinajs.cn/list={sina_symbol(code)}",
            headers={**HEADERS, "Referer": "https://finance.sina.com.cn/"},
            timeout=10,
        )
        resp.encoding = "gbk"
        text = resp.text
        match = re.search(r'"([^"]*)"', text)
        if not match:
            return None
        fields = match.group(1).split(",")
        if len(fields) < 32:
            return None
        return {
            "name": fields[0],
            "open": safe_float(fields[1]),
            "prev_close": safe_float(fields[2]),
            "price": safe_float(fields[3]),
            "high": safe_float(fields[4]),
            "low": safe_float(fields[5]),
            "volume": safe_float(fields[8]),
            "amount": safe_float(fields[9]),
            "date": fields[30] if len(fields) > 30 else "",
            "time": fields[31] if len(fields) > 31 else "",
            "source": "sina",
        }
    except Exception as exc:
        print(f"[WARN] 新浪行情失败 {code}: {exc}")
        return None


def valid_quote(quote):
    if not quote:
        return False
    price = quote.get("price")
    prev = quote.get("prev_close")
    if price is None or price <= 0:
        return False
    if prev is not None and prev <= 0:
        return False
    # 成交量为 0 且价格等于昨收，通常可能是停牌或未成交。
    if quote.get("volume") == 0 and abs(price - (prev or price)) < 1e-6:
        return False
    return True


# =========================
# 技术指标
# =========================

def moving_average(values, period):
    if len(values) < period:
        return None
    return sum(values[-period:]) / period


def calc_kdj(highs, lows, closes, n=9, m1=3, m2=3):
    if len(closes) < n + m1 + m2:
        return None

    k = 50.0
    d = 50.0
    k_values = []
    d_values = []

    for i in range(len(closes)):
        start = max(0, i - n + 1)
        hh = max(highs[start:i + 1])
        ll = min(lows[start:i + 1])
        rsv = 50.0 if hh == ll else (closes[i] - ll) / (hh - ll) * 100.0
        k = (m1 - 1) / m1 * k + 1 / m1 * rsv
        d = (m2 - 1) / m2 * d + 1 / m2 * k
        k_values.append(k)
        d_values.append(d)

    return k_values, d_values


def detect_signal(records, quote=None):
    """返回信号字典或 None。"""
    if not records or len(records) < 80:
        return None

    # 数据必须在最近 MAX_DAY_LAG 个自然日内，避免退市、长期停牌残留。
    last_date = records[-1]["date"]
    if (now_cn().date() - last_date).days > MAX_DAY_LAG:
        return None

    closes = [r["close"] for r in records]
    highs = [r["high"] for r in records]
    lows = [r["low"] for r in records]
    volumes = [r["volume"] for r in records]

    ma5 = moving_average(closes, 5)
    ma10 = moving_average(closes, 10)
    ma20 = moving_average(closes, 20)
    ma30 = moving_average(closes, 30)
    ma60 = moving_average(closes, 60)

    if None in {ma20, ma30, ma60}:
        return None

    # 中期趋势：均线多头，且收盘站在 MA20 上。
    if not (ma20 > ma30 > ma60 and closes[-1] > ma20):
        return None

    # 回踩：近 8 日最低接近 MA20，但没有有效跌破。
    recent = records[-PULLBACK_DAYS:]
    recent_low = min(x["low"] for x in recent)
    if not (ma20 * PULLBACK_LOW <= recent_low <= ma20 * PULLBACK_HIGH):
        return None

    # 最新一根阳线，并且收盘高于前一日收盘。
    if not (closes[-1] > records[-1]["open"] and closes[-1] > closes[-2]):
        return None

    # 量能：温和放大，不能是异常天量；前一日不能极端缩量。
    vol_short = moving_average(volumes, VOL_MA_SHORT)
    vol_long = moving_average(volumes, VOL_MA_LONG)
    if not vol_short or not vol_long or vol_long <= 0:
        return None

    volume_ratio = vol_short / vol_long
    if not (VOL_LOW_RATIO <= volume_ratio <= VOL_HIGH_RATIO):
        return None
    if volumes[-1] < volumes[-2] * VOL_RISE_RATIO:
        return None

    # 涨幅与乖离约束，避免追高。
    bias = closes[-1] / ma20 - 1
    if not (MIN_BIAS_MA20 <= bias <= MAX_BIAS_MA20):
        return None

    if len(closes) >= 6 and closes[-6] > 0:
        gain_5 = closes[-1] / closes[-6] - 1
        if gain_5 > MAX_5D_GAIN:
            return None
    else:
        gain_5 = None

    if len(closes) >= 11 and closes[-11] > 0:
        gain_10 = closes[-1] / closes[-11] - 1
        if gain_10 > MAX_10D_GAIN:
            return None
    else:
        gain_10 = None

    # 闪崩过滤：最近 15 日不能有单日暴跌超过阈值。
    for r in records[-FLASH_CRASH_DAYS:]:
        idx = records.index(r)
        if idx == 0:
            continue
        prev_close = records[idx - 1]["close"]
        if prev_close > 0 and r["close"] / prev_close <= FLASH_CRASH_LIMIT:
            return None

    # KDJ：K 向上且不过热。
    kdj = calc_kdj(highs, lows, closes, KDJ_N, KDJ_M1, KDJ_M2)
    if kdj is None:
        return None
    k_values, d_values = kdj
    if len(k_values) < 2:
        return None
    k_now, k_prev = k_values[-1], k_values[-2]
    d_now = d_values[-1]
    if not (KDJ_K_MIN <= k_now <= KDJ_K_MAX and k_now > k_prev and k_now > d_now):
        return None

    # 实时行情交叉校验。
    price = closes[-1]
    change_pct = None
    turnover = None
    quote_time = ""

    if quote and valid_quote(quote):
        qprice = quote.get("price")
        qprev = quote.get("prev_close")
        if qprice is not None:
            # 行情价和日线收盘价偏差超过 3%，可能是停牌、除权或数据错误。
            if price > 0 and abs(qprice / price - 1) > 0.03:
                return None
            price = qprice
        if qprev and qprev > 0:
            change_pct = (price / qprev - 1) * 100
        turnover = quote.get("turnover")
        quote_time = quote.get("quote_time") or quote.get("time") or ""

    if price <= MIN_PRICE:
        return None
    if turnover is not None and turnover > MAX_TURNOVER:
        return None

    return {
        "signal_date": last_date.isoformat(),
        "price": round(price, 2),
        "change_pct": round(change_pct, 2) if change_pct is not None else "",
        "turnover": round(turnover, 2) if turnover is not None else "",
        "ma20": round(ma20, 3),
        "ma30": round(ma30, 3),
        "ma60": round(ma60, 3),
        "kdj_k": round(k_now, 2),
        "volume_ratio": round(volume_ratio, 2),
        "gain_5": round(gain_5, 4) if gain_5 is not None else "",
        "gain_10": round(gain_10, 4) if gain_10 is not None else "",
        "quote_time": quote_time,
        "reason": "均线多头、回踩MA20、放量阳线、KDJ向上",
    }


# =========================
# 元数据
# =========================

def enrich_meta(code, info, quotes, meta_cache):
    item = dict(info or {})

    q = quotes.get(code)
    if q:
        if not item.get("name"):
            item["name"] = q.get("name", "")
        if item.get("price") is None:
            item["price"] = q.get("price")
        if item.get("turnover") is None:
            item["turnover"] = q.get("turnover")

    old = meta_cache.get(code, {}) if isinstance(meta_cache, dict) else {}
    for key in ["industry", "company_type", "controller", "name"]:
        if not item.get(key) and old.get(key):
            item[key] = old[key]

    return item


# =========================
# 钉钉
# =========================

def dingtalk_sign(secret, timestamp):
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac_sha256(secret.encode("utf-8"), string_to_sign.encode("utf-8"))
    return quote_plus(base64_b64encode(digest))


def hmac_sha256(key, msg):
    import hmac
    return hmac.new(key, msg, hashlib.sha256).digest()


def base64_b64encode(data):
    import base64
    return base64.b64encode(data).decode("utf-8")


def quote_plus(text):
    from urllib.parse import quote_plus
    return quote_plus(text)


def send_dingtalk(signals, run_time):
    if not PUSH_URL:
        print("[WARN] 未配置 PUSH_URL，跳过钉钉推送")
        return False

    url = PUSH_URL
    if PUSH_SECRET:
        ts = int(time.time() * 1000)
        sep = "&" if "?" in url else "?"
        url = f"{url}{sep}timestamp={ts}&sign={dingtalk_sign(PUSH_SECRET, ts)}"

    if not signals:
        title = "小韩MA买入监控：今日无新增信号"
        text = f"### 小韩 MA 买入监控\n\n运行时间：{run_time}\n\n本次未发现符合条件的新信号。"
    else:
        title = f"小韩MA买入监控：发现 {len(signals)} 条信号"
        lines = [
            f"### 小韩 MA 买入监控",
            "",
            f"运行时间：{run_time}",
            f"信号数量：{len(signals)}",
            "",
        ]
        for i, s in enumerate(signals, 1):
            lines.extend([
                f"**{i}. {s.get('name') or s['code']}（{s['code']}）**",
                f"- 信号日期：{s.get('signal_date')}",
                f"- 现价：{s.get('price')} 元",
                f"- 涨跌幅：{s.get('change_pct')}%",
                f"- 换手率：{s.get('turnover')}%",
                f"- 行业：{s.get('industry') or '未知'}",
                f"- 企业性质：{s.get('company_type') or '未知'}",
                f"- 实际控制人：{s.get('controller') or '未知'}",
                f"- MA20/30/60：{s.get('ma20')}/{s.get('ma30')}/{s.get('ma60')}",
                f"- KDJ-K：{s.get('kdj_k')}，量比：{s.get('volume_ratio')}",
                f"- 逻辑：{s.get('reason')}",
                "",
            ])
        text = "\n".join(lines)

    payload = {
        "msgtype": "markdown",
        "markdown": {"title": title, "text": text},
    }

    try:
        resp = requests.post(url, json=payload, timeout=15)
        data = resp.json()
        if data.get("errcode") == 0:
            print("[INFO] 钉钉消息发送成功")
            return True
        print(f"[ERROR] 钉钉发送失败：{data}")
        return False
    except Exception as exc:
        print(f"[ERROR] 钉钉请求异常：{exc}")
        return False


# =========================
# 扫描主流程
# =========================

def is_trading_day(now):
    # GitHub Actions 运行时按北京时间判断；周末不扫描。
    return now.weekday() < 5


def load_scan_state():
    state = load_json(SCAN_CACHE_JSON, {})
    if not isinstance(state, dict):
        state = {}
    state.setdefault("date", "")
    state.setdefault("codes", [])
    state.setdefault("next_index", 0)
    return state


def save_scan_state(state):
    save_json(SCAN_CACHE_JSON, state)


def main():
    started = time.time()
    run_time = now_cn().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[INFO] 开始运行：{run_time}")

    if not FORCE_RUN and not ONLY_CODES and not is_trading_day(now_cn()):
        print("[INFO] 今天非交易日，跳过扫描。手动测试请设置 FORCE_RUN=true")
        return 0

    universe = load_universe()

    if ONLY_CODES:
        codes = [normalize_code(c) for c in ONLY_CODES if normalize_code(c)]
        print(f"[INFO] 调试模式，仅扫描：{codes}")
    else:
        codes = universe_codes(universe)
        print(f"[INFO] 当前在市非 ST 主板股票：{len(codes)} 只")

    if not codes:
        print("[WARN] 股票池为空")
        send_dingtalk([], run_time)
        return 0

    # 下载/校验通达信数据。
    tdx_ok = download_tdx_data()

    # 断点续扫。
    scan_state = load_scan_state()
    today = now_cn().date().isoformat()
    if scan_state.get("date") != today or scan_state.get("codes") != codes:
        scan_state = {
            "date": today,
            "codes": codes,
            "next_index": 0,
            "updated_at": run_time,
        }

    start_index = int(scan_state.get("next_index", 0))
    if start_index >= len(codes):
        start_index = 0

    seen = load_json(SEEN_JSON, {})
    if not isinstance(seen, dict):
        seen = {}

    meta_cache = load_json(META_CACHE_JSON, {})
    if not isinstance(meta_cache, dict):
        meta_cache = {}

    # 先批量取行情，用于停牌、价格、名称和换手率校验。
    print("[INFO] 批量获取腾讯实时行情")
    quote_codes = codes if len(codes) <= 1500 else codes[:MAX_FINAL_CANDIDATES]
    quotes = fetch_tencent_quotes(quote_codes)

    # 如果是调试少量股票，腾讯失败时用新浪兜底。
    if ONLY_CODES:
        for code in codes:
            if not valid_quote(quotes.get(code)):
                q = fetch_sina_quote(code)
                if q:
                    quotes[code] = q

    candidates = []
    processed = 0
    local_budget = min(QUICK_LOCAL_BUDGET_SEC, QUICK_SCAN_SECONDS - 20)
    deadline = started + max(30, local_budget)

    for idx in range(start_index, len(codes)):
        if time.time() > deadline and not ONLY_CODES:
            print(f"[INFO] 达到本地扫描时间预算，断点保存到 {idx}/{len(codes)}")
            scan_state["next_index"] = idx
            scan_state["updated_at"] = run_time
            save_scan_state(scan_state)
            break

        code = codes[idx]
        processed += 1
        info = enrich_meta(code, universe.get(code, {}), quotes, meta_cache)

        # 在线股票池名称风险过滤。
        if is_risk_name(info.get("name")):
            continue

        # 实时行情已经确认停牌或无有效价格时，不进入计算。
        q = quotes.get(code)
        if q and not valid_quote(q):
            continue

        records = parse_tdx_day(tdx_day_path(code)) if tdx_ok else []

        # 本地没有数据时，可选择在线日 K；这里保留接口位，避免在 Action 中强依赖。
        if not records and ALLOW_ONLINE_QUOTES and ONLY_CODES:
            records = fetch_online_daily_kline(code)

        signal = detect_signal(records, q)
        if not signal:
            continue

        # 去重与冷却。
        key = signal_key(code, signal["signal_date"])
        last = seen.get(code)
        if key in seen:
            print(f"[INFO] 已推送，跳过：{key}")
            continue

        if isinstance(last, dict):
            last_date = last.get("signal_date")
            if last_date and last_date >= signal["signal_date"]:
                continue

        row = {
            "scan_time": run_time,
            "signal_date": signal["signal_date"],
            "code": code,
            "name": info.get("name") or q.get("name") if q else info.get("name", ""),
            "price": signal["price"],
            "change_pct": signal["change_pct"],
            "turnover": signal["turnover"],
            "industry": info.get("industry", ""),
            "company_type": info.get("company_type", ""),
            "controller": info.get("controller", ""),
            "ma20": signal["ma20"],
            "ma30": signal["ma30"],
            "ma60": signal["ma60"],
            "kdj_k": signal["kdj_k"],
            "volume_ratio": signal["volume_ratio"],
            "reason": signal["reason"],
            "source": "tdx+tencent" if q else "tdx",
        }

        candidates.append(row)
        seen[key] = {
            "code": code,
            "signal_date": signal["signal_date"],
            "name": row["name"],
            "price": row["price"],
            "pushed_at": run_time,
        }

        # 控制单次推送数量，避免消息过长。
        if len(candidates) >= MAX_FINAL_CANDIDATES:
            print("[INFO] 达到候选数量上限")
            break

    # 保存元数据和状态。
    for code, info in universe.items():
        if code in quotes:
            meta_cache[code] = enrich_meta(code, info, quotes, meta_cache)
    save_json(META_CACHE_JSON, meta_cache)
    save_json(SEEN_JSON, seen)

    # 写入 CSV。
    for row in candidates:
        append_signal(row)

    # 若本轮没有扫完，保留 next_index；扫完则归零。
    if scan_state.get("next_index", 0) >= len(codes):
        scan_state["next_index"] = 0
    scan_state["updated_at"] = run_time
    save_scan_state(scan_state)

    print(f"[INFO] 本轮处理 {processed} 只，新增信号 {len(candidates)} 条")

    # 钉钉只推送新增信号；无新增时不发送打扰消息。
    if candidates:
        send_dingtalk(candidates, run_time)
    else:
        print("[INFO] 无新增信号，不发送钉钉消息")

    elapsed = time.time() - started
    print(f"[INFO] 完成，耗时 {elapsed:.1f} 秒")
    return 0


def fetch_online_daily_kline(code):
    """
    可选在线日 K 兜底。
    腾讯前复权日线接口；调试模式下使用。
    """
    symbol = tencent_symbol(code)
    url = (
        f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?"
        f"param={symbol