# -*- coding: utf-8 -*-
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
ALLOW_ONLINE = os.getenv("ALLOW_ONLINE_QUOTES", "true").lower() in {"1", "true", "yes"}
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
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://quote.eastmoney.com/",
}


def num(value, default=None):
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return float(value) if value == value else default
    text = str(value).strip()
    if text in {"", "-", "--", "None", "null"}:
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
    return TDX_DIR / "vipdoc" / market(code) / "lday" / f"{market(code)}{code}.day"


def read_json(path, default):
    if not path.exists():
        return default
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return default


def write_json(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(path)


def risk_name(name):
    text = str(name or "").upper()
    return any(x in text for x in ("ST", "*ST", "退", "PT"))


def download_tdx():
    marker = TDX_DIR / ".ready"
    if marker.exists() and (tdx_file("600000").exists() or tdx_file("000001").exists()):
        print("[INFO] 通达信数据已存在")
        return True

    if not TDX_URL:
        return False

    zip_path = CACHE_DIR / "hsjday.zip"
    try:
        print("[INFO] 下载通达信数据")
        with requests.get(TDX_URL, headers=HEADERS, stream=True, timeout=(15, 120)) as resp:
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
        marker.write_text(datetime.now().isoformat(), encoding="utf-8")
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


def fetch_universe():
    if ONLY_CODES:
        return {
            c: {"code": c, "name": "", "industry": "", "company_type": "", "controller": ""}
            for c in ONLY_CODES
        }

    today = datetime.now().date().isoformat()
    cached = read_json(UNIVERSE_JSON, {})
    if cached.get("date") == today and cached.get("stocks"):
        return cached["stocks"]

    result = {}
    fields = "f2,f8,f12,f14,f100,f102,f103"
    fs_list = ["m:1+t:2", "m:0+t:6"]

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
                data = resp.json()
                diff = (data.get("data") or {}).get("diff") or []
            except Exception as exc:
                print(f"[WARN] 股票池第 {page} 页失败：{exc}")
                break

            if not diff:
                break

            for item in diff:
                code = code6(item.get("f12"))
                name = str(item.get("f14") or "").strip()
                if code and name:
                    result[code] = {
                        "code": code,
                        "name": name,
                        "price": num(item.get("f2")),
                        "turnover": num(item.get("f8")),
                        "industry": str(item.get("f100") or "").strip(),
                        "company_type": str(item.get("f102") or "").strip(),
                        "controller": str(item.get("f103") or "").strip(),
                    }

            if len(diff) < 5000:
                break
            time.sleep(0.12)

    write_json(UNIVERSE_JSON, {
        "date": today,
        "updated_at": datetime.now().isoformat(timespec="seconds"),
        "stocks": result,
    })
    return result


def fetch_quotes(codes):
    result = {}
    for i in range(0, len(codes), 60):
        batch = codes[i:i + 60]
        symbols = ",".join(market(c) + c for c in batch)
        try:
            resp = requests.get(f"https://qt.gtimg.cn/q={symbols}", headers=HEADERS, timeout=12)
            resp.encoding = "gbk"
            for line in resp.text.splitlines():
                match = re.search(r'v_([a-z]{2}\d{6})="([^"]*)"', line)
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
                }
        except Exception as exc:
            print(f"[WARN] 腾讯行情失败：{exc}")
        time.sleep(0.1)
    return result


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


def kdj(highs, lows, closes):
    if len(closes) < 12:
        return None
    k = 50.0
    d = 50.0
    ks = []
    ds = []

    for i in range(len(closes)):
        start = max(0, i - 8)
        hh = max(highs[start:i + 1])
        ll = min(lows[start:i + 1])
        rsv = 50.0 if hh == ll else (closes[i] - ll) / (hh - ll) * 100
        k = 2 / 3 * k + 1 / 3 * rsv
        d = 2 / 3 * d + 1 / 3 * k
        ks.append(k)
        ds.append(d)

    return ks, ds


def signal(rows, quote):
    if not rows or len(rows) < 80:
        return None
    if (datetime.now().date() - rows[-1]["date"]).days > MAX_DAY_LAG:
        return None

    closes = [x["close"] for x in rows]
    highs = [x["high"] for x in rows]
    lows = [x["low"] for x in rows]
    vols = [x["volume"] for x in rows]

    m20, m30, m60 = ma(closes, 20), ma(closes, 30), ma(closes, 60)
    if None in {m20, m30, m60}:
        return None
    if not (m20 > m30 > m60 and closes[-1] > m20):
        return None

    recent_low = min(x["low"] for x in rows[-8:])
    if not m20 * 0.95 <= recent_low <= m20 * 1.03:
        return None

    if not (closes[-1] > rows[-1]["open"] and closes[-1] > closes[-2]):
        return None

    v5, v20 = ma(vols, 5), ma(vols, 20)
    if not v5 or not v20 or v20 <= 0:
        return None
    vr = v5 / v20
    if not 0.9 <= vr <= 2.2 or vols[-1] < vols[-2] * 1.1:
        return None

    bias = closes[-1] / m20 - 1
    if not -0.025 <= bias <= 0.055:
        return None

    if len(closes) >= 6 and closes[-6] > 0:
        if closes[-1] / closes[-6] - 1 > 0.18:
            return None
    if len(closes) >= 11 and closes[-11] > 0:
        if closes[-1] / closes[-11] - 1 > 0.25:
            return None

    for i in range(max(1, len(rows) - 15), len(rows)):
        if rows[i - 1]["close"] > 0 and rows[i]["close"] / rows[i - 1]["close"] <= 0.92:
            return None

    kdj_data = kdj(highs, lows, closes)
    if not kdj_data:
        return None
    ks, ds = kdj_data
    if not (45 <= ks[-1] <= 75 and ks[-1] > ks[-2] and ks[-1] > ds[-1]):
        return None

    price = closes[-1]
    change = ""
    turnover = ""
    quote_time = ""

    if quote and quote.get("price") and quote.get("prev_close"):
        qp = quote["price"]
        if abs(qp / price - 1) > 0.03:
            return None
        price = qp
        change = round((qp / quote["prev_close"] - 1) * 100, 2)
        turnover = round(quote.get("turnover") or 0, 2) if quote.get("turnover") is not None else ""
        quote_time = quote.get("quote_time", "")

    if price <= MIN_PRICE:
        return None
    if turnover != "" and turnover > MAX_TURNOVER:
        return None

    return {
        "signal_date": rows[-1]["date"].isoformat(),
        "price": round(price, 2),
        "change_pct": change,
        "turnover": turnover,
        "ma20": round(m20, 3),
        "ma30": round(m30, 3),
        "ma60": round(m60, 3),
        "kdj_k": round(ks[-1], 2),
        "volume_ratio": round(vr, 2),
        "quote_time": quote_time,
        "reason": "均线多头、回踩MA20、放量阳线、KDJ向上",
    }


def append_csv(row):
    fields = [
        "scan_time", "signal_date", "code", "name", "price", "change_pct",
        "turnover", "industry", "company_type", "controller", "ma20",
        "ma30", "ma60", "kdj_k", "volume_ratio", "reason",
    ]
    exists = SIGNALS_CSV.exists()
    with SIGNALS_CSV.open("a", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        if not exists:
            writer.writeheader()
        writer.writerow({k: row.get(k, "") for k in fields})


def sign(secret, timestamp):
    digest = hmac.new(
        secret.encode(),
        f"{timestamp}\n{secret}".encode(),
        hashlib.sha256,
    ).digest()
    return quote_plus(__import__("base64").b64encode(digest).decode())


def push_dingtalk(items, run_time):
    if not PUSH_URL:
        print("[WARN] 未配置 PUSH_URL")
        return False

    url = PUSH_URL
    if PUSH_SECRET:
        ts = int(time.time() * 1000)
        sep = "&" if "?" in url else "?"
        url = f"{url}{sep}timestamp={ts}&sign={sign(PUSH_SECRET, ts)}"

    if not items:
        text = f"### 小韩MA买入监控\n\n运行时间：{run_time}\n\n本次无新增信号。"
        title = "小韩MA买入监控：无新增信号"
    else:
        lines = ["### 小韩MA买入监控", "", f"运行时间：{run_time}", f"新增信号：{len(items)}", ""]
        for i, x in enumerate(items, 1):
            lines.extend([
                f"**{i}. {x.get('name') or x['code']}（{x['code']}）**",
                f"- 信号日期：{x['signal_date']}",
                f"- 现价：{x['price']} 元",
                f"- 涨跌幅：{x['change_pct']}%",
                f"- 换手率：{x['turnover']}%",
                f"- 行业：{x.get('industry') or '未知'}",
                f"- 企业性质：{x.get('company_type') or '未知'}",
                f"- 实际控制人：{x.get('controller') or '未知'}",
                f"- MA：{x['ma20']}/{x['ma30']}/{x['ma60']}",
                f"- KDJ-K：{x['kdj_k']}，量比：{x['volume_ratio']}",
                f"- 逻辑：{x['reason']}",
                "",
            ])
        text = "\n".join(lines)
        title = f"小韩MA买入监控：{len(items)} 条信号"

    try:
        resp = requests.post(
            url,
            json={"msgtype": "markdown", "markdown": {"title": title, "text": text}},
            timeout=15,
        )
        data = resp.json()
        if data.get("errcode") == 0:
            print("[INFO] 钉钉发送成功")
            return True
        print(f"[ERROR] 钉钉失败：{data}")
        return False
    except Exception as exc:
        print(f"[ERROR] 钉钉异常：{exc}")
        return False


def main():
    started = time.time()
    run_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[INFO] 开始运行 {run_time}")

    if not FORCE_RUN and not ONLY_CODES and datetime.now().weekday() >= 5:
        print("[INFO] 周末跳过")
        return 0

    universe = fetch_universe()
    if ONLY_CODES:
        codes = [code6(x) for x in ONLY_CODES]
    else:
        codes = []
        for code, info in universe.items():
            if re.fullmatch(r"[036]\d{5}", code) and not risk_name(info.get("name")):
                codes.append(code)
        codes.sort()

    print(f"[INFO] 待扫描：{len(codes)} 只")
    if not codes:
        return 0

    tdx_ok = download_tdx()
    quotes = fetch_quotes(codes[:1500])

    seen = read_json(SEEN_JSON, {})
    if not isinstance(seen, dict):
        seen = {}

    scan = read_json(SCAN_JSON, {})
    if not isinstance(scan, dict):
        scan = {}

    today = datetime.now().date().isoformat()
    if scan.get("date") != today or scan.get("codes") != codes:
        scan = {"date": today, "codes": codes, "next_index": 0}

    start = int(scan.get("next_index", 0))
    if start >= len(codes):
        start = 0

    found = []
    deadline = started + 220
    for index in range(start, len(codes)):
        if time.time() > deadline and not ONLY_CODES:
            scan["next_index"] = index
            write_json(SCAN_JSON, scan)
            print(f"[INFO] 时间预算结束，断点 {index}/{len(codes)}")
            break

        code = codes[index]
        info = universe.get(code, {})
        quote = quotes.get(code)

        if risk_name(info.get("name")):
            continue
        if quote and not (quote.get("price") and quote.get("prev_close")):
            continue

        rows = parse_day(tdx_file(code)) if tdx_ok else []
        if not rows and ALLOW_ONLINE and ONLY_CODES:
            rows = online_kline(code)

        result = signal(rows, quote)
        if not result:
            continue

        key = f"{code}|{result['signal_date']}"
        if key in seen:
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

    write_json(SEEN_JSON, seen)

    if scan.get("next_index", 0) >= len(codes):
        scan["next_index"] = 0
    write_json(SCAN_JSON, scan)

    for row in found:
        append_csv(row)

    print(f"[INFO] 新增信号：{len(found)} 条")
    if found:
        push_dingtalk(found, run_time)

    print(f"[INFO] 完成，耗时 {time.time() - started:.1f} 秒")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"[FATAL] {type(exc).__name__}: {exc}")
        raise
