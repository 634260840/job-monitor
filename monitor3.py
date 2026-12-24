# -*- coding: utf-8 -*-
"""
小韩 MA 买入信号监控
"""

import csv
import hashlib
import hmac
import json
import os
import re
import sys
import time
import zipfile
from datetime import datetime
from pathlib import Path
from urllib.parse import quote_plus

import requests

# =========================
# 基础路径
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

# =========================
# 环境变量
# =========================

PUSH_URL = os.getenv("PUSH_URL", "").strip()
PUSH_SECRET = os.getenv("PUSH_SECRET", "").strip()

FORCE_RUN = os.getenv("FORCE_RUN", "false").lower() in {
    "1", "true", "yes", "on"
}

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
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/120.0 Safari/537.36"
    ),
    "Referer": "https://quote.eastmoney.com/",
}


# =========================
# 通用函数
# =========================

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
    text = re.sub(r"\D", "", str(code or ""))
    return text[-6:] if len(text) >= 6 else text


def market_prefix(code):
    if code.startswith(("60", "68", "90")):
        return "sh"
    if code.startswith(("00", "30", "20")):
        return "sz"
    if code.startswith(("4", "8", "92")):
        return "bj"
    return "sh" if code.startswith("6") else "sz"


def tencent_symbol(code):
    return f"{market_prefix(code)}{code}"


def sina_symbol(code):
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


def normalize_date(value):
    if isinstance(value, datetime):
        return value.date().isoformat()

    text = str(value or "").strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    if len(text) >= 10:
        return text[:10]
    return text


def is_risk_name(name):
    text = str(name or "").upper()
    return any(x in text for x in ["ST", "*ST", "退", "PT"])


# =========================
# 通达信日线
# =========================

def tdx_day_path(code):
    prefix = market_prefix(code)
    return TDX_DIR / "vipdoc" / prefix / "lday" / f"{prefix}{code}.day"


def parse_tdx_day(path):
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

            if not (19900101 <= date_int <= 21000101):
                continue
            if close_p <= 0 or high_p <= 0 or low_p <= 0:
                continue

            year = date_int // 10000
            month = (date_int // 100) % 100
            day = date_int % 100

            try:
                date = datetime(year, month, day).date()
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
    marker = TDX_DIR / ".ready"

    if marker.exists() and (
        tdx_day_path("600000").exists() or
        tdx_day_path("000001").exists()
    ):
        print("[INFO] 通达信数据已存在，跳过下载")
        return True

    if not TDX_RELEASE_URL:
        print("[WARN] 未配置 TDX_RELEASE_URL")
        return False

    print(f"[INFO] 下载通达信日线：{TDX_RELEASE_URL}")
    tmp_zip = CACHE_DIR / "hsjday.zip"

    try:
        with requests.get(
            TDX_RELEASE_URL,
            headers=HEADERS,
            stream=True,
            timeout=(15, 120),
        ) as resp:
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

        marker.write_text(
            datetime.now().isoformat(timespec="seconds"),
            encoding="utf-8",
        )
        print("[INFO] 通达信数据解压完成")
        return True
    except Exception as exc:
        print(f"[ERROR] 通达信数据下载/解压失败：{exc}")
        return False


# =========================
# 当前在市股票池
# =========================

def fetch_universe_eastmoney():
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

                result[code] = {
                    "code": code,
                    "name": name,
                    "price": safe_float(item.get("f2")),
                    "turnover": safe_float(item.get("f8")),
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


def universe_codes(universe):
    codes = []

    for code, info in universe.items():
        if not re.fullmatch(r"[036]\d{5}", code):
            continue
        if is_risk_name(info.get("name")):
            continue
        codes.append(code)

    return sorted(codes)


def load_universe():
    today = datetime.now().date().isoformat()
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

    if universe:
        save_json(UNIVERSE_JSON, {
            "date": today,
            "updated_at": datetime.now().isoformat(timespec="seconds"),
            "stocks": universe,
        })

    return universe


# =========================
# 实时行情
# =========================

def fetch_tencent_quotes(codes):
    result = {}
    if not codes:
        return result

    for i in range(0, len(codes), 60):
        batch = codes[i:i + 60]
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
            headers={
                **HEADERS,
                "Referer": "https://finance.sina.com.cn/",
            },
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
            "date": fields[30],
            "time": fields[31],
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

    if quote.get("volume") == 0:
        if prev is None or abs(price - prev) < 1e-6:
            return False

    return True


# =========================
# 在线日 K 兜底
# =========================

def fetch_online_daily_kline(code):
    symbol = tencent_symbol(code)
    url = (
        "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?"
        f"param={symbol},day,,,260,qfq"
    )

    try:
        resp = requests.get(url, headers=HEADERS, timeout=12)
        resp.raise_for_status()
        data = resp.json()

        node = data.get("data", {}).get(symbol, {})
        rows = node.get("qfqday") or node.get("day") or []

        result = []

        for item in rows:
            if len(item) < 6:
                continue

            try:
                date = datetime.strptime(item[0], "%Y-%m-%d").date()
                result.append({
                    "date": date,
                    "open": float(item[1]),
                    "close": float(item[2]),
                    "high": float(item[3]),
                    "low": float(item[4]),
                    "volume": float(item[5]),
                    "amount": float(item[6]) if len(item) > 6 else 0.0,
                })
            except Exception:
                continue

        return result
    except Exception as exc:
        print(f"[WARN] 在线日 K 获取失败 {code}: {exc}")
        return []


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

        if hh == ll:
            rsv = 50.0
        else:
            rsv = (closes[i] - ll) / (hh - ll) * 100.0

        k = (m1 - 1) / m1 * k + 1 / m1 * rsv
        d = (m2 - 1) / m2 * d + 1 / m2 * k

        k_values.append(k)
        d_values.append(d)

    return k_values, d_values


def detect_signal(records, quote=None):
    if not records or len(records) < 80:
        return None

    last_date = records[-1]["date"]

    if (datetime.now().date() - last_date).days > MAX_DAY_LAG:
        return None

    closes = [r["close"] for r in records]
    highs = [r["high"] for r in records]
    lows = [r["low"] for r in records]
    volumes = [r["volume"] for r in records]

    ma20 = moving_average(closes, 20)
    ma30 = moving_average(closes, 30)
    ma60 = moving_average(closes, 60)

    if None in {ma20, ma30, ma60}:
        return None

    if not (ma20 > ma30 > ma60 and closes[-1] > ma20):
        return None

    recent = records[-PULLBACK_DAYS:]
    recent_low = min(x["low"] for x in recent)

    if not (
        ma20 * PULLBACK_LOW <= recent_low <= ma20 * PULLBACK_HIGH
    ):
        return None

    if not (
        closes[-1] > records[-1]["open"]
        and closes[-1] > closes[-2]
    ):
        return None

    vol_short = moving_average(volumes, VOL_MA_SHORT)
    vol_long = moving_average(volumes, VOL_MA_LONG)

    if not vol_short or not vol_long or vol_long <= 0:
        return None

    volume_ratio = vol_short / vol_long

    if not (VOL_LOW_RATIO <= volume_ratio <= VOL_HIGH_RATIO):
        return None

    if volumes[-1] < volumes[-2] * VOL_RISE_RATIO:
        return None

    bias = closes[-1] / ma20 - 1

    if not (MIN_BIAS_MA20 <= bias <= MAX_BIAS_MA20):
        return None

    gain_5 = None
    if len(closes) >= 6 and closes[-6] > 0:
        gain_5 = closes[-1] / closes[-6] - 1
        if gain_5 > MAX_5D_GAIN:
            return None

    gain_10 = None
    if len(closes) >= 11 and closes[-11] > 0:
        gain_10 = closes[-1] / closes[-11] - 1
        if gain_10 > MAX_10D_GAIN:
            return None

    for index, record in enumerate(records[-FLASH_CRASH_DAYS:]):
        real_index = len(records) - FLASH_CRASH_DAYS + index
        if real_index == 0:
            continue

        prev_close = records[real_index - 1]["close"]
        if prev_close > 0 and record["close"] / prev_close <= FLASH_CRASH_LIMIT:
            return None

    kdj = calc_kdj(
        highs,
        lows,
        closes,
        KDJ_N,
        KDJ_M1,
        KDJ_M2,
    )

    if kdj is None:
        return None

    k_values, d_values = kdj
    k_now = k_values[-1]
    k_prev = k_values[-2]
    d_now = d_values[-1]

    if not (
        KDJ_K_MIN <= k_now <= KDJ_K_MAX
        and k_now > k_prev
        and k_now > d_now
    ):
        return None

    price = closes[-1]
    change_pct = None
    turnover = None
    quote_time = ""

    if quote and valid_quote(quote):
        qprice = quote.get("price")
        qprev = quote.get("prev_close")

        if qprice is not None:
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
        "change_pct": (
            round(change_pct, 2) if change_pct is not None else ""
        ),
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
# 元数据、CSV、去重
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

    for key in ["name", "industry", "company_type", "controller"]:
        if not item.get(key) and old.get(key):
            item[key] = old[key]

    return item


def append_signal(row):
    fieldnames = [
        "scan_time",
        "signal_date",
        "code",
        "name",
        "price",
        "change_pct",
        "turnover",
        "industry",
        "company_type",
        "controller",
        "ma20",
        "ma30",
        "ma60",
        "kdj_k",
        "volume_ratio",
        "reason",
        "source",
    ]

    exists = SIGNALS_CSV.exists()

    with SIGNALS_CSV.open(
        "a", encoding="utf-8-sig", newline=""
    ) as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)

        if not exists:
            writer.writeheader()

        writer.writerow({
            key: row.get(key, "") for key in fieldnames
        })


def signal_key(code, signal_date):
    return f"{code}|{signal_date}"


def load_scan_state():
    state = load_json(SCAN_CACHE_JSON, {})
    if not isinstance(state, dict):
        state = {}

    state.setdefault("date", "")
    state.setdefault("codes", [])
    state.setdefault("next_index", 0)
    return state


# =========================
# 钉钉推送
# =========================

def dingtalk_sign(secret, timestamp):
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac.new(
        secret.encode("utf-8"),
        string_to_sign.encode("utf-8"),
        hashlib.sha256,
    ).digest()

    return quote_plus(
        __import__("base64").b64encode(digest).decode("utf-8")
    )


def send_dingtalk(signals, run_time):
    if not PUSH_URL:
        print("[WARN] 未配置 PUSH_URL，跳过钉钉推送")
        return False

    url = PUSH_URL

    if PUSH_SECRET:
        timestamp = int(time.time() * 1000)
        separator = "&" if "?" in url else "?"
        url = (
            f"{url}{separator}"
            f"timestamp={timestamp}"
            f"&sign={dingtalk_sign(PUSH_SECRET, timestamp)}"
        )

    if not signals:
        title = "小韩MA买入监控：今日无新增信号"
        text = (
            "### 小韩 MA 买入监控\n\n"
            f"运行时间：{run_time}\n\n"
            "本次未发现符合条件的新信号。"
        )
    else:
        title = f"小韩MA买入监控：发现 {len(signals)} 条信号"
        lines = [
            "### 小韩 MA 买入监控",
            "",
            f"运行时间：{run_time}",
            f"信号数量：{len(signals)}",
            "",
        ]

        for index, item in enumerate(signals, 1):
            lines.extend([
                f"**{index}. {item.get('name') or item['code']}（{item['code']}）**",
                f"- 信号日期：{item.get('signal_date')}",
                f"- 现价：{item.get('price')} 元",
                f"- 涨跌幅：{item.get('change_pct')}%",
                f"- 换手率：{item.get('turnover')}%",
                f"- 行业：{item.get('industry') or '未知'}",
                f"- 企业性质：{item.get('company_type') or '未知'}",
                f"- 实际控制人：{item.get('controller') or '未知'}",
                f"- MA20/30/60："
                f"{item.get('ma20')}/{item.get('ma30')}/{item.get('ma60')}",
                f"- KDJ-K：{item.get('kdj_k')}，"
                f"量比：{item.get('volume_ratio')}",
                f"- 逻辑：{item.get('reason')}",
                "",
            ])

        text = "\n".join(lines)

    payload = {
        "msgtype": "markdown",
        "markdown": {
            "title": title,
            "text": text,
        },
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
# 主流程
# =========================

def main():
    started = time.time()
    run_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[INFO] 开始运行：{run_time}")

    if not FORCE_RUN and not ONLY_CODES and datetime.now().weekday() >= 5:
        print("[INFO] 今天是非交易日，跳过扫描")
        return 0

    universe = load_universe()

    if ONLY_CODES:
        codes = [normalize_code(x) for x in ONLY_CODES if normalize_code(x)]
        print(f"[INFO] 调试模式，仅扫描：{codes}")
    else:
        codes = universe_codes(universe)
        print(f"[INFO] 当前在市非 ST 主板股票：{len(codes)} 只")

    if not codes:
        print("[WARN] 股票池为空")
        return 0

    tdx_ok = download_tdx_data()

    scan_state = load_scan_state()
    today = datetime.now().date().isoformat()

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

    quote_limit = len(codes) if len(codes) <= 1500 else MAX_FINAL_CANDIDATES
    print("[INFO] 批量获取腾讯实时行情")
    quotes = fetch_tencent_quotes(codes[:quote_limit])

    if ONLY_CODES:
        for code in codes:
            if not valid_quote(quotes.get(code)):
                quote = fetch_sina_quote(code)
                if quote:
                    quotes[code] = quote

    candidates = []
    processed = 0
    deadline = started + max(
        30,
        min(QUICK_LOCAL_BUDGET_SEC, QUICK_SCAN_SECONDS - 20),
    )

    for index in range(start_index, len(codes)):
        if time.time() > deadline and not ONLY_CODES:
            print(
                f"[INFO] 达到扫描时间预算，"
                f"断点保存到 {index}/{len(codes)}"
            )
            scan_state["next_index"] = index
            scan_state["updated_at"] = run_time
            save_json(SCAN_CACHE_JSON, scan_state)
            break

        code = codes[index]
        processed += 1

        info = enrich_meta(
            code,
            universe.get(code, {}),
            quotes,
            meta_cache,
        )

        if is_risk_name(info.get("name")):
            continue

        quote = quotes.get(code)
        if quote and not valid_quote(quote):
            continue

        records = []

        if tdx_ok:
            records = parse_tdx_day(tdx_day_path(code))

        if not records and ALLOW_ONLINE_QUOTES and ONLY_CODES:
            records = fetch_online_daily_kline(code)

        signal = detect_signal(records, quote)
        if not signal:
            continue

        key = signal_key(code, signal["signal_date"])

        if key in seen:
            print(f"[INFO] 已推送，跳过：{key}")
            continue

        last = seen.get(code)
        if isinstance(last, dict):
            last_date = last.get("signal_date")
            if last_date and last_date >= signal["signal_date"]:
                continue

        name = info.get("name", "")
        if not name and quote:
            name = quote.get("name", "")

        row = {
            "scan_time": run_time,
            "signal_date": signal["signal_date"],
            "code": code,
            "name": name,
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
            "source": "tdx+tencent" if quote else "tdx",
        }

        candidates.append(row)

        seen[key] = {
            "code": code,
            "signal_date": signal["signal_date"],
            "name": name,
            "price": signal["price"],
            "pushed_at": run_time,
        }

        if len(candidates) >= MAX_FINAL_CANDIDATES:
            print("[INFO] 达到候选数量上限")
            break

    for code, info in universe.items():
        if code in quotes:
            meta_cache[code] = enrich_meta(
                code,
                info,
                quotes,
                meta_cache,
            )

    save_json(META_CACHE_JSON, meta_cache)
    save_json(SEEN_JSON, seen)

    for row in candidates:
        append_signal(row)

    if scan_state.get("next_index", 0) >= len(codes):
        scan_state["next_index"] = 0

    scan_state["updated_at"] = run_time
    save_json(SCAN_CACHE_JSON, scan_state)

    print(
        f"[INFO] 本轮处理 {processed} 只，"
        f"新增信号 {len(candidates)} 条"
    )

    if candidates:
        send_dingtalk(candidates, run_time)
    else:
        print("[INFO] 无新增信号，不发送钉钉消息")

    print(f"[INFO] 完成，耗时 {time.time() - started:.1f} 秒")
    return 0


if __name__ == "__main__":
    try:
  