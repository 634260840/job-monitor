# -*- coding: utf-8 -*-
import base64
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

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
TDX_DIR = DATA_DIR / "tdx"
CACHE_DIR = DATA_DIR / "cache"

SIGNALS_CSV = DATA_DIR / "signals.csv"
SEEN_JSON = DATA_DIR / "seen.json"
SCAN_JSON = DATA_DIR / "scan_cache.json"
META_JSON = DATA_DIR / "meta_cache.json"
UNIVERSE_JSON = DATA_DIR / "universe.json"

DATA_DIR.mkdir(parents=True, exist_ok=True)
TDX_DIR.mkdir(parents=True, exist_ok=True)
CACHE_DIR.mkdir(parents=True, exist_ok=True)

PUSH_URL = os.getenv("PUSH_URL", "").strip()
PUSH_SECRET = os.getenv("PUSH_SECRET", "").strip()
FORCE_RUN = os.getenv("FORCE_RUN", "false").lower() in {"1", "true", "yes"}

ONLY_CODES = [
    x.strip()
    for x in os.getenv("ONLY_CODES", "").replace("，", ",").split(",")
    if x.strip()
]

ALLOW_ONLINE = os.getenv(
    "ALLOW_ONLINE_QUOTES", "true"
).lower() in {"1", "true", "yes"}

MAX_DAY_LAG = int(os.getenv("MAX_DAY_LAG", "5"))
MIN_PRICE = float(os.getenv("MIN_PRICE", "2.0"))
MAX_TURNOVER = float(os.getenv("MAX_TURNOVER", "15"))

TDX_URL = os.getenv(
    "TDX_RELEASE_URL",
    "https://github.com/634260840/job-monitor/releases/download/tdx-data/hsjday.zip",
)

TDX_SHA256 = os.getenv(
    "TDX_SHA256",
    "cc5cc66e08ee1617aa1011288199f7b98fef8ea13cd0ab74131b84b5b89fa90c",
).lower()

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0 Safari/537.36",
    "Referer": "https://finance.sina.com.cn/",
}

SINA_API = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeData"
)
SINA_COUNT_API = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeStockCount"
)


def num(value, default=None):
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


def code6(value):
    text = re.sub(r"\D", "", str(value or ""))
    return text[-6:] if len(text) >= 6 else text


def market(code):
    if code.startswith(("60", "68", "90")):
        return "sh"
    if code.startswith(("00", "30", "20")):
        return "sz"
    if code.startswith(("4", "8", "92")):
        return "bj"
    return "sh" if code.startswith("6") else "sz"


def tdx_file(code):
    """优先标准目录；实际存在性由 find_tdx_file 兼容多层目录。"""
    return (
        TDX_DIR
        / "vipdoc"
        / market(code)
        / "lday"
        / f"{market(code)}{code}.day"
    )


def find_tdx_file(code):
    standard = tdx_file(code)
    if standard.exists():
        return standard

    matches = list(TDX_DIR.rglob(f"{market(code)}{code}.day"))
    if matches:
        return matches[0]

    matches = list(TDX_DIR.rglob(f"{code}.day"))
    return matches[0] if matches else standard


def read_json(path, default):
    if not path.exists():
        return default

    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def write_json(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(
        json.dumps(data, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    tmp.replace(path)


def risk_name(name):
    text = str(name or "").upper()
    return any(x in text for x in ("ST", "*ST", "退", "PT"))


def is_main_board(code):
    """只保留沪深主板，排除创业板、科创板、北交所。"""
    if not re.fullmatch(r"[006]\d{5}", code):
        return False

    if code.startswith(("688", "300", "301", "900", "200")):
        return False

    return True


def download_tdx():
    marker = TDX_DIR / ".ready"

    if marker.exists() and (
        find_tdx_file("600000").exists() or find_tdx_file("000001").exists()
    ):
        print("[INFO] 通达信数据已存在")
        return True

    if not TDX_URL:
        print("[WARN] 未配置 TDX_RELEASE_URL")
        return False

    zip_path = CACHE_DIR / "hsjday.zip"

    try:
        print("[INFO] 下载通达信数据")
        with requests.get(
            TDX_URL,
            headers=HEADERS,
            stream=True,
            timeout=(15, 180),
        ) as resp:
            resp.raise_for_status()
            with zip_path.open("wb") as f:
                for chunk in resp.iter_content(1024 * 1024):
                    if chunk:
                        f.write(chunk)

        digest = hashlib.sha256(zip_path.read_bytes()).hexdigest()

        if TDX_SHA256 and digest != TDX_SHA256:
            print(f"[ERROR] SHA256 不匹配：{digest}")
            return False

        with zipfile.ZipFile(zip_path) as zf:
            zf.extractall(TDX_DIR)

        marker.write_text(
            datetime.now().isoformat(timespec="seconds"),
            encoding="utf-8",
        )

        print("[INFO] 通达信数据解压完成")
        return True

    except Exception as exc:
        print(f"[WARN] 通达信下载失败：{exc}")
        return False


def parse_day(path):
    if not path.exists() or path.stat().st_size < 32:
        return []

    rows = []

    try:
        raw = path.read_bytes()

        for i in range(0, len(raw) - 31, 32):
            item = raw[i:i + 32]

            date_int = int.from_bytes(item[0:4], "little")
            if not 19900101 <= date_int <= 21000101:
                continue

            year = date_int // 10000
            month = (date_int // 100) % 100
            day = date_int % 100

            try:
                date = datetime(year, month, day).date()
            except ValueError:
                continue

            close = int.from_bytes(item[16:20], "little") / 100.0
            if close <= 0:
                continue

            rows.append({
                "date": date,
                "open": int.from_bytes(item[4:8], "little") / 100.0,
                "high": int.from_bytes(item[8:12], "little") / 100.0,
                "low": int.from_bytes(item[12:16], "little") / 100.0,
                "close": close,
                "volume": float.from_bytes(item[24:28], "little"),
            })

    except Exception as exc:
        print(f"[WARN] 解析失败 {path.name}: {exc}")

    rows.sort(key=lambda x: x["date"])
    return rows


def fetch_sina_count(node):
    try:
        resp = requests.get(
            SINA_COUNT_API,
            params={"node": node},
            headers=HEADERS,
            timeout=15,
        )
        text = resp.text.strip().strip('"')
        return int(text)
    except Exception as exc:
        print(f"[WARN] 新浪总数查询失败 {node}: {exc}")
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
                SINA_API,
                params=params,
                headers=HEADERS,
                timeout=15,
            )

            text = resp.text.strip()
            if not text.startswith("["):
                last_error = text[:160]
                time.sleep(0.6 * (attempt + 1))
                continue

            return json.loads(text)
        except Exception as exc:
            last_error = str(exc)
            time.sleep(0.6 * (attempt + 1))

    raise ValueError(last_error or "empty response")


def fetch_sina_universe():
    """使用 hs_a 全市场节点；新浪每页最多返回 100 条。"""
    result = {}
    nodes = ["hs_a", "sh_a", "sz_a"]
    page_size = 100

    for node in nodes:
        node_count = fetch_sina_count(node)
        max_pages = 200
        if node_count:
            max_pages = min(200, (node_count // page_size) + 3)

        print(f"[INFO] 新浪节点 {node}，总数约 {node_count}")

        empty_streak = 0

        for page in range(1, max_pages + 1):
            try:
                items = fetch_sina_page(node, page, page_size)

                if not items:
                    break

                for item in items:
                    code = code6(item.get("code") or item.get("symbol"))
                    name = str(item.get("name") or "").strip()

                    if not code or not name or risk_name(name):
                        continue

                    if not is_main_board(code):
                        continue

                    result[code] = {
                        "code": code,
                        "name": name,
                        "price": num(item.get("trade")),
                        "turnover": num(item.get("turnoverratio")),
                        "industry": str(item.get("industry") or "").strip(),
                        "company_type": "",
                        "controller": "",
                        "source": "sina",
                    }

                if len(items) < page_size:
                    break

                empty_streak = 0
                time.sleep(0.08)

            except Exception as exc:
                print(f"[WARN] 新浪 {node} 第 {page} 页失败：{exc}")
                # hs_a 偶发空页时，仍继续后续页码；后续 sh_a/sz_a 会补数据。
                time.sleep(0.5)

    print(f"[INFO] 新浪股票池：{len(result)} 只")
    return result


def fetch_tdx_universe():
    """通达信本地文件兜底，递归查找，兼容不同解压目录。"""
    result = {}

    try:
        for pattern in ("sh*.day", "sz*.day"):
            for path in TDX_DIR.rglob(pattern):
                code = code6(path.stem[2:])

                if not is_main_board(code):
                    continue

                result[code] = {
                    "code": code,
                    "name": "",
                    "price": None,
                    "turnover": None,
                    "industry": "",
                    "company_type": "",
                    "controller": "",
                    "source": "tdx_file",
                }

        # 某些压缩包可能是纯 6 位文件名
        for path in TDX_DIR.rglob("*.day"):
            code = code6(path.stem)
            if code and is_main_board(code):
                result.setdefault(code, {
                    "code": code,
                    "name": "",
                    "price": None,
                    "turnover": None,
                    "industry": "",
                    "company_type": "",
                    "controller": "",
                    "source": "tdx_file",
                })

    except Exception as exc:
        print(f"[WARN] 通达信股票池兜底失败：{exc}")

    print(f"[INFO] 通达信本地股票池：{len(result)} 只")
    return result


def fetch_universe():
    if ONLY_CODES:
        print(f"[INFO] 调试模式股票池：{ONLY_CODES}")
        return {
            code: {
                "code": code,
                "name": "",
                "price": None,
                "turnover": None,
                "industry": "",
                "company_type": "",
                "controller": "",
                "source": "only_codes",
            }
            for code in ONLY_CODES
        }

    today = datetime.now().date().isoformat()
    cached = read_json(UNIVERSE_JSON, {})

    if cached.get("date") == today and cached.get("stocks"):
        print(
            f"[INFO] 使用今日股票池缓存："
            f"{len(cached['stocks'])} 只"
        )
        return cached["stocks"]

    universe = fetch_sina_universe()

    # 新浪偶发空页时，通达信文件池负责补齐；通达信存在时也会补名称以外的代码。
    if len(universe) < 2500:
        print("[INFO] 新浪股票池数量不足，使用通达信本地文件兜底")
        tdx_universe = fetch_tdx_universe()
        tdx_universe.update(universe)
        universe = tdx_universe
    else:
        # 即使新浪数量正常，也合并通达信中可能漏掉的代码。
        tdx_universe = fetch_tdx_universe()
        tdx_universe.update(universe)
        universe = tdx_universe

    print(f"[INFO] 最终股票池数量：{len(universe)}")

    if universe:
        write_json(UNIVERSE_JSON, {
            "date": today,
            "updated_at": datetime.now().isoformat(timespec="seconds"),
            "stocks": universe,
        })

    return universe


def fetch_tencent_quotes(codes):
    result = {}

    for i in range(0, len(codes), 60):
        batch = codes[i:i + 60]
        symbols = ",".join(market(c) + c for c in batch)

        try:
            resp = requests.get(
                f"https://qt.gtimg.cn/q={symbols}",
                headers=HEADERS,
                timeout=12,
            )
            resp.encoding = "gbk"

            for line in resp.text.splitlines():
                match = re.search(
                    r'v_([a-z]{2}\d{6})="([^"]*)"',
                    line,
                )
                if not match:
                    continue

                fields = match.group(2).split("~")
                if len(fields) < 39:
                    continue

                code = match.group(1)[2:]

                result[code] = {
                    "name": fields[1],
                    "price": num(fields[3]),
                    "prev_close": num(fields[4]),
                    "open": num(fields[5]),
                    "high": num(fields[33]),
                    "low": num(fields[34]),
                    "turnover": num(fields[38]),
                    "quote_time": fields[30],
                    "source": "tencent",
                }

        except Exception as exc:
            print(f"[WARN] 腾讯行情失败：{exc}")

        time.sleep(0.1)

    return result


def fetch_sina_quote(code):
    try:
        resp = requests.get(
            f"https://hq.sinajs.cn/list={market(code)}{code}",
            headers=HEADERS,
            timeout=10,
        )
        resp.encoding = "gbk"

        match = re.search(r'"([^"]*)"', resp.text)
        if not match:
            return None

        fields = match.group(1).split(",")
        if len(fields) < 32:
            return None

        return {
            "name": fields[0],
            "open": num(fields[1]),
            "prev_close": num(fields[2]),
            "price": num(fields[3]),
            "high": num(fields[4]),
            "low": num(fields[5]),
            "volume": num(fields[8]),
            "amount": num(fields[9]),
            "quote_time": f"{fields[30]} {fields[31]}",
            "source": "sina",
        }

    except Exception as exc:
        print(f"[WARN] 新浪行情失败 {code}: {exc}")
        return None


def valid_quote(quote):
    if not quote:
        return False

    price = quote.get("price")
    prev_close = quote.get("prev_close")

    if price is None or price <= 0:
        return False

    if prev_close is not None and prev_close <= 0:
        return False

    return True


def online_kline(code):
    symbol = market(code) + code
    url = (
        "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?"
        f"param={symbol},day,,,260,qfq"
    )

    try:
        resp = requests.get(url, headers=HEADERS, timeout=12)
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
                })
            except Exception:
                continue

        return result

    except Exception as exc:
        print(f"[WARN] 在线日K失败 {code}: {exc}")
        return []


def ma(values, period):
    if len(values) < period:
        return None
    return sum(values[-period:]) / period


def calc_kdj(highs, lows, closes):
    if len(closes) < 12:
        return None

    k = 50.0
    d = 50.0
    k_values = []
    d_values = []

    for i in range(len(closes)):
        start = max(0, i - 8)
        hh = max(highs[start:i + 1])
        ll = min(lows[start:i + 1])

        if hh == ll:
            rsv = 50.0
        else:
            rsv = (closes[i] - ll) / (hh - ll) * 100.0

        k = 2 / 3 * k + 1 / 3 * rsv
        d = 2 / 3 * d + 1 / 3 * k

        k_values.append(k)
        d_values.append(d)

    return k_values, d_values


def detect_signal(rows, quote):
    if not rows or len(rows) < 80:
        return None

    if (datetime.now().date() - rows[-1]["date"]).days > MAX_DAY_LAG:
        return None

    closes = [x["close"] for x in rows]
    highs = [x["high"] for x in rows]
    lows = [x["low"] for x in rows]
    volumes = [x["volume"] for x in rows]

    ma20 = ma(closes, 20)
    ma30 = ma(closes, 30)
    ma60 = ma(closes, 60)

    if None in {ma20, ma30, ma60}:
        return None

    if not (ma20 > ma30 > ma60 and closes[-1] > ma20):
        return None

    recent_low = min(x["low"] for x in rows[-8:])

    if not ma20 * 0.95 <= recent_low <= ma20 * 1.03:
        return None

    if not (
        closes[-1] > rows[-1]["open"]
        and closes[-1] > closes[-2]
    ):
        return None

    vol5 = ma(volumes, 5)
    vol20 = ma(volumes, 20)

    if not vol5 or not vol20 or vol20 <= 0:
        return None

    volume_ratio = vol5 / vol20

    if not 0.9 <= volume_ratio <= 2.2:
        return None

    if volumes[-1] < volumes[-2] * 1.1:
        return None

    bias = closes[-1] / ma20 - 1
    if not -0.025 <= bias <= 0.055:
        return None

    if len(closes) >= 6 and closes[-6] > 0:
        if closes[-1] / closes[-6] - 1 > 0.18:
            return None

    if len(closes) >= 11 and closes[-11] > 0:
        if closes[-1] / closes[-11] - 1 > 0.25:
            return None

    for i in range(max(1, len(rows) - 15), len(rows)):
        prev_close = rows[i - 1]["close"]
        if prev_close > 0 and rows[i]["close"] / prev_close <= 0.92:
            return None

    kdj_data = calc_kdj(highs, lows, closes)
    if not kdj_data:
        return None

    k_values, d_values = kdj_data

    if not (
        45 <= k_values[-1] <= 75
        and k_values[-1] > k_values[-2]
        and k_values[-1] > d_values[-1]
    ):
        return None

    price = closes[-1]
    change_pct = ""
    turnover = ""
    quote_time = ""

    if quote and valid_quote(quote):
        qprice = quote.get("price")
        qprev = quote.get("prev_close")

        if qprice is not None:
            if price > 0 and abs(qprice / price - 1) > 0.03:
                return None
            price = qprice

        if qprev and qprev > 0:
            change_pct = round((price / qprev - 1) * 100, 2)

        if quote.get("turnover") is not None:
            turnover = round(quote["turnover"], 2)

        quote_time = quote.get("quote_time", "")

    if price <= MIN_PRICE:
        return None

    if turnover != "" and turnover > MAX_TURNOVER:
        return None

    return {
        "signal_date": rows[-1]["date"].isoformat(),
        "price": round(price, 2),
        "change_pct": change_pct,
        "turnover": turnover,
        "ma20": round(ma20, 3),
        "ma30": round(ma30, 3),
        "ma60": round(ma60, 3),
        "kdj_k": round(k_values[-1], 2),
        "volume_ratio": round(volume_ratio, 2),
        "quote_time": quote_time,
        "reason": "均线多头、回踩MA20、放量阳线、KDJ向上",
    }


def append_csv(row):
    fields = [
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
    ]

    exists = SIGNALS_CSV.exists()

    with SIGNALS_CSV.open(
        "a", encoding="utf-8-sig", newline=""
    ) as f:
        writer = csv.DictWriter(f, fieldnames=fields)

        if not exists:
            writer.writeheader()

        writer.writerow({
            key: row.get(key, "") for key in fields
        })


def dingtalk_sign(secret, timestamp):
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac.new(
        secret.encode("utf-8"),
        string_to_sign.encode("utf-8"),
        hashlib.sha256,
    ).digest()

    return quote_plus(base64.b64encode(digest).decode("utf-8"))


def send_dingtalk(items, run_time):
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

    if not items:
        title = "小韩MA买入监控：今日无新增信号"
        text = (
            "### 小韩 MA 买入监控\n\n"
            f"运行时间：{run_time}\n\n"
            "本次未发现符合条件的新信号。"
        )
    else:
        title = f"小韩MA买入监控：发现 {len(items)} 条信号"
        lines = [
            "### 小韩 MA 买入监控",
            "",
            f"运行时间：{run_time}",
            f"信号数量：{len(items)}",
            "",
        ]

        for index, item in enumerate(items, 1):
            lines.extend([
                f"**{index}. {item.get('name') or item['code']}（{item['code']}）**",
                f"- 信号日期：{item.get('signal_date')}",
                f"- 现价：{item.get('price')} 元",
                f"- 涨跌幅：{item.get('change_pct')}%",
                f"- 换手率：{item.get('turnover')}%",
                f"- 行业：{item.get('industry') or '未知'}",
                f"- 企业性质：{item.get('company_type') or '未知'}",
                f"- 实际控制人：{item.get('controller') or '未知'}",
                f"- MA20/30/60：{item.get('ma20')}/{item.get('ma30')}/{item.get('ma60')}",
                f"- KDJ-K：{item.get('kdj_k')}，量比：{item.get('volume_ratio')}",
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


def main():
    started = time.time()
    run_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print(f"[INFO] 开始运行：{run_time}")

    if not FORCE_RUN and not ONLY_CODES and datetime.now().weekday() >= 5:
        print("[INFO] 今天是非交易日，跳过扫描")
        return 0

    universe = fetch_universe()

    if ONLY_CODES:
        codes = [code6(x) for x in ONLY_CODES]
    else:
        codes = []

        for code, info in universe.items():
            if not is_main_board(code):
                continue

            if risk_name(info.get("name")):
                continue

            codes.append(code)

        codes.sort()

    print(f"[INFO] 待扫描股票：{len(codes)} 只")

    if not codes:
        print("[WARN] 股票池为空，本次不扫描")
        return 0

    tdx_ok = download_tdx()

    quote_limit = len(codes) if ONLY_CODES else 1500
    quotes = fetch_tencent_quotes(codes[:quote_limit])

    for code in codes[:quote_limit]:
        if not valid_quote(quotes.get(code)):
            quote = fetch_sina_quote(code)
            if quote:
                quotes[code] = quote

    seen = read_json(SEEN_JSON, {})
    if not isinstance(seen, dict):
        seen = {}

    scan_state = read_json(SCAN_JSON, {})
    if not isinstance(scan_state, dict):
        scan_state = {}

    today = datetime.now().date().isoformat()

    if scan_state.get("date") != today or scan_state.get("codes") != codes:
        scan_state = {
            "date": today,
            "codes": codes,
            "next_index": 0,
        }

    start_index = int(scan_state.get("next_index", 0))

    if start_index >= len(codes):
        start_index = 0

    found = []
    deadline = started + 220

    for index in range(start_index, len(codes)):
        if time.time() > deadline and not ONLY_CODES:
            scan_state["next_index"] = index
            write_json(SCAN_JSON, scan_state)
            print(f"[INFO] 达到时间预算，断点：{index}/{len(codes)}")
            break

        code = codes[index]
        info = universe.get(code, {})
        quote = quotes.get(code)

        if risk_name(info.get("name")):
            continue

        if quote and not valid_quote(quote):
            continue

        rows = []

        if tdx_ok:
            rows = parse_day(find_tdx_file(code))

        if not rows and ALLOW_ONLINE and (ONLY_CODES or not tdx_ok):
            rows = online_kline(code)

        result = detect_signal(rows, quote)
        if not result:
            continue

        key = f"{code}|{result['signal_date']}"

        if key in seen:
            print(f"[INFO] 已推送，跳过：{key}")
            continue

        name = info.get("name") or (quote or {}).get("name") or ""

        row = {
            "scan_time": run_time,
            "code": code,
            "name": name,
            "industry": info.get("industry", ""),
            "company_type": info.get("company_type", ""),
            "controller": info.get("controller", ""),
            **result,
        }

        found.append(row)

        seen[key] = {
            "code": code,
            "signal_date": result["signal_date"],
            "name": name,
            "price": result["price"],
            "pushed_at": run_time,
        }

    if scan_state.get("next_index", 0) >= len(codes):
        scan_state["next_index"] = 0

    write_json(SCAN_JSON, scan_state)
    write_json(SEEN_JSON, seen)

    for row in found:
        append_csv(row)

    print(f"[INFO] 本轮新增信号：{len(found)} 条")

    if found:
        send_dingtalk(found, run_time)
    else:
        print("[INFO] 无新增信号")

    print(f"[INFO] 完成，耗时 {time.time() - started:.1f} 秒")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"[FATAL] {type(exc).__name__}: {exc}")
        raise
