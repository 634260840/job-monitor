import os
import io
import sys
import json
import time
import zipfile
import hashlib
import requests
from pathlib import Path
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

# ===================== 基础配置 =====================

BASE_DIR = Path(__file__).resolve().parent
TDX_DIR = BASE_DIR / "tdx_data"
TMP_DIR = BASE_DIR / "update_tmp"
SEEN_FILE = BASE_DIR / "seen_ids_all.json"
SIGNAL_LOG = BASE_DIR / "信号记录.txt"
ZIP_FILE = TMP_DIR / "hsjday.zip"

RELEASE_URL = os.getenv(
    "TDX_RELEASE_URL",
    "https://github.com/634260840/job-monitor/releases/download/tdx-data/hsjday.zip",
).strip()

RELEASE_SHA256 = os.getenv(
    "TDX_SHA256",
    "cc5cc66e08ee1617aa1011288199f7b98fef8ea13cd0ab74131b84b5b89fa90c",
).strip().lower()

MAX_DAY_LAG = int(os.getenv("MAX_DAY_LAG", "7"))
FORCE_RUN = os.getenv("FORCE_RUN", "false").lower() in {"1", "true", "yes", "on"}

# 测试时可设置，例如：ONLY_CODES=600000,000001
ONLY_CODES = {
    x.strip()
    for x in os.getenv("ONLY_CODES", "").split(",")
    if x.strip()
}

PUSH_URL = os.getenv("PUSH_URL", "").strip()
PUSH_SECRET = os.getenv("PUSH_SECRET", "").strip()

# 只扫描沪深主板，跳过北交所
PREFIXES = ("600", "601", "603", "605", "000", "001", "002", "003")

# 钉钉每条消息最大长度，留一些余量
MAX_MESSAGE_CHARS = 18000

# ===================== 通用工具 =====================

def now_cn() -> datetime:
    return datetime.now(timezone(timedelta(hours=8)))


def log(message: str) -> None:
    print(f"[{now_cn().strftime('%Y-%m-%d %H:%M:%S')}] {message}", flush=True)


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def is_trade_date_recent(last_date: pd.Timestamp) -> bool:
    if pd.isna(last_date):
        return False
    return (now_cn().date() - last_date.date()).days <= MAX_DAY_LAG


# ===================== 下载与解压 =====================

def download_release() -> None:
    TMP_DIR.mkdir(parents=True, exist_ok=True)

    if not RELEASE_URL:
        raise RuntimeError("未配置 TDX_RELEASE_URL")

    # 已下载且校验通过，就不重复下载
    if ZIP_FILE.exists() and RELEASE_SHA256:
        try:
            actual = sha256_file(ZIP_FILE)
            if actual == RELEASE_SHA256:
                log(f"Release 压缩包已存在且 SHA256 校验通过：{ZIP_FILE}")
                return
        except Exception:
            pass

    log(f"开始下载 Release：{RELEASE_URL}")
    temp_file = ZIP_FILE.with_suffix(".download")

    headers = {
        "User-Agent": "Mozilla/5.0 GitHub Actions Stock Monitor",
        "Accept": "application/octet-stream, */*",
    }

    max_retries = 5
    last_error = None

    for attempt in range(1, max_retries + 1):
        try:
            resume_pos = temp_file.stat().st_size if temp_file.exists() else 0
            req_headers = dict(headers)

            if resume_pos > 0:
                req_headers["Range"] = f"bytes={resume_pos}-"

            log(f"第 {attempt}/{max_retries} 次下载，断点位置：{resume_pos} 字节")

            with requests.get(
                RELEASE_URL,
                headers=req_headers,
                stream=True,
                timeout=(30, 120),
                allow_redirects=True,
            ) as response:
                if response.status_code not in (200, 206):
                    raise RuntimeError(
                        f"HTTP {response.status_code}：{response.text[:300]}"
                    )

                mode = "ab" if response.status_code == 206 and resume_pos else "wb"
                if mode == "wb":
                    resume_pos = 0

                total = int(response.headers.get("Content-Length", 0))
                downloaded = resume_pos
                start_time = time.time()
                last_print = 0.0

                with temp_file.open(mode) as f:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if not chunk:
                            continue
                        f.write(chunk)
                        downloaded += len(chunk)

                        now = time.time()
                        if now - last_print >= 10:
                            speed = downloaded / max(now - start_time, 1) / 1024 / 1024
                            if total:
                                percent = downloaded * 100 / (total + resume_pos)
                                log(
                                    f"已下载 {downloaded / 1024 / 1024:.1f} MB，"
                                    f"{percent:.1f}%，{speed:.2f} MB/s"
                                )
                            else:
                                log(
                                    f"已下载 {downloaded / 1024 / 1024:.1f} MB，"
                                    f"{speed:.2f} MB/s"
                                )
                            last_print = now

            # 下载结束后校验
            actual = sha256_file(temp_file)
            if RELEASE_SHA256 and actual != RELEASE_SHA256:
                raise RuntimeError(
                    f"SHA256 校验失败。\n"
                    f"期望：{RELEASE_SHA256}\n"
                    f"实际：{actual}"
                )

            temp_file.replace(ZIP_FILE)
            log(f"下载完成并校验通过：{ZIP_FILE}")
            return

        except Exception as e:
            last_error = e
            log(f"下载失败：{type(e).__name__}: {e}")
            if attempt < max_retries:
                wait = min(10 * attempt, 60)
                log(f"{wait} 秒后重试")
                time.sleep(wait)

    raise RuntimeError(f"Release 下载失败：{last_error}")


def extract_zip() -> None:
    TDX_DIR.mkdir(parents=True, exist_ok=True)
    log(f"开始解压：{ZIP_FILE}")

    with zipfile.ZipFile(ZIP_FILE) as zf:
        bad = zf.testzip()
        if bad:
            raise RuntimeError(f"ZIP 内文件损坏：{bad}")
        zf.extractall(TDX_DIR)

    log(f"解压完成：{TDX_DIR}")


def find_day_files() -> list[Path]:
    files = []

    # 兼容两种目录结构：
    # 1. vipdoc/sh/lday/sh600000.day
    # 2. sh/lday/sh600000.day
    for path in TDX_DIR.rglob("*.day"):
        name = path.name.lower()
        code = name.replace(".day", "").replace("sh", "").replace("sz", "")

        if len(code) != 6 or not code.isdigit():
            continue
        if not code.startswith(PREFIXES):
            continue
        if ONLY_CODES and code not in ONLY_CODES:
            continue

        files.append(path)

    files.sort()
    return files


def code_from_path(path: Path) -> str:
    name = path.name.lower()
    code = name.replace(".day", "")
    code = code.replace("sh", "").replace("sz", "")
    return code


# ===================== 通达信日线读取 =====================

def read_day_file(path: Path) -> pd.DataFrame:
    """
    通达信 .day 每条记录 32 字节：
    date(int32), open(int32), high(int32), low(int32), close(int32),
    amount(float32), volume(int32), reserved(int32)
    价格通常需要除以 100。
    """
    raw = path.read_bytes()
    record_size = 32

    if len(raw) % record_size != 0:
        raise ValueError(f"文件长度不是 32 字节整数倍：{path}")

    dtype = np.dtype([
        ("date", "<i4"),
        ("open", "<i4"),
        ("high", "<i4"),
        ("low", "<i4"),
        ("close", "<i4"),
        ("amount", "<f4"),
        ("volume", "<i4"),
        ("reserved", "<i4"),
    ])

    arr = np.frombuffer(raw, dtype=dtype)
    df = pd.DataFrame({
        "date": pd.to_datetime(arr["date"].astype(str), format="%Y%m%d", errors="coerce"),
        "open": arr["open"].astype(float) / 100.0,
        "high": arr["high"].astype(float) / 100.0,
        "low": arr["low"].astype(float) / 100.0,
        "close": arr["close"].astype(float) / 100.0,
        "amount": arr["amount"].astype(float),
        "volume": arr["volume"].astype(float),
    })

    df = df.dropna(subset=["date", "open", "high", "low", "close"])
    df = df[df["close"] > 0]
    df = df.drop_duplicates(subset=["date"]).sort_values("date")
    df = df.reset_index(drop=True)
    return df


# ===================== 指标与信号 =====================

def add_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()

    for n in (5, 10, 20, 30, 55, 60):
        df[f"ma{n}"] = df["close"].rolling(n, min_periods=n).mean()

    # 55 日高低点
    df["hhv55"] = df["high"].rolling(55, min_periods=55).max()
    df["llv55"] = df["low"].rolling(55, min_periods=55).min()

    # 类 KDJ
    low9 = df["low"].rolling(9, min_periods=9).min()
    high9 = df["high"].rolling(9, min_periods=9).max()
    rsv = (df["close"] - low9) / (high9 - low9) * 100
    rsv = rsv.replace([np.inf, -np.inf], np.nan)

    df["k"] = rsv.ewm(alpha=1 / 3, adjust=False).mean()
    df["d"] = df["k"].ewm(alpha=1 / 3, adjust=False).mean()
    df["j"] = 3 * df["k"] - 2 * df["d"]

    # 趋势线，对应通达信公式中的平滑逻辑
    df["trend_raw"] = (df["close"] - df["llv55"]) / (df["hhv55"] - df["llv55"]) * 100
    df["trend_raw"] = df["trend_raw"].replace([np.inf, -np.inf], np.nan)
    df["trend"] = df["trend_raw"].ewm(alpha=1 / 3, adjust=False).mean()

    # MACD
    ema12 = df["close"].ewm(span=12, adjust=False).mean()
    ema26 = df["close"].ewm(span=26, adjust=False).mean()
    df["dif"] = ema12 - ema26
    df["dea"] = df["dif"].ewm(span=9, adjust=False).mean()
    df["macd"] = (df["dif"] - df["dea"]) * 2

    # 成交量均线
    df["vol_ma5"] = df["volume"].rolling(5, min_periods=5).mean()
    df["vol_ma10"] = df["volume"].rolling(10, min_periods=10).mean()

    return df


def detect_signals(code: str, df: pd.DataFrame) -> list[dict]:
    """
    读取完整历史，维护持仓状态。

    买入：
    趋势线上穿 11，且满足均线、MACD、量价、中线等条件。

    卖出：
    趋势线由 >=89 下穿 <89，且收盘价低于 MA10 或 DIF 低于 DEA。
    """
    if len(df) < 60:
        return []

    df = add_indicators(df)
    signals = []

    # 状态机
    holding = False
    ever_buy = False
    ever_sell = False
    last_buy_date = None
    last_sell_date = None

    # 从第 55 根开始，保证大部分指标可用
    for i in range(55, len(df)):
        row = df.iloc[i]
        prev = df.iloc[i - 1]

        required = [
            "ma5", "ma10", "ma20", "ma30", "ma60",
            "trend", "dif", "dea", "vol_ma5", "vol_ma10"
        ]
        if any(pd.isna(row[x]) or pd.isna(prev[x]) for x in required):
            continue

        date = row["date"].strftime("%Y-%m-%d")
        close = float(row["close"])
        high = float(row["high"])
        low = float(row["low"])
        volume = float(row["volume"])

        # 趋势线上穿 11：前值小于 11，当前大于等于 11
        trend_cross_up = prev["trend"] < 11 and row["trend"] >= 11

        # 趋势线由 89 上方下穿：前值大于等于 89，当前小于 89
        trend_cross_down = prev["trend"] >= 89 and row["trend"] < 89

        # 买入条件
        ma_stand = close > row["ma20"] and row["ma5"] > row["ma10"] > row["ma20"]
        macd_bull = row["dif"] > row["dea"] and row["macd"] > 0
        volume_ok = volume > row["vol_ma5"] and volume > row["vol_ma10"]
        not_high = close <= row["ma60"] * 1.25
        price_red = close > row["open"]
        midline_ok = close >= row["ma60"]

        buy_condition = (
            trend_cross_up
            and ma_stand
            and macd_bull
            and volume_ok
            and not_high
            and price_red
            and midline_ok
            and not holding
        )

        # 卖出条件
        sell_condition = (
            trend_cross_down
            and close > row["ma60"]
            and (close < row["ma10"] or row["dif"] < row["dea"])
            and holding
        )

        if buy_condition:
            signal_id = f"{code}_买入_{date}"
            signals.append({
                "id": signal_id,
                "code": code,
                "type": "买入",
                "date": date,
                "price": close,
                "trend": float(row["trend"]),
                "dif": float(row["dif"]),
                "dea": float(row["dea"]),
                "ma5": float(row["ma5"]),
                "ma10": float(row["ma10"]),
                "ma20": float(row["ma20"]),
                "ma60": float(row["ma60"]),
                "volume": volume,
                "reason": "趋势线上穿11，均线多头、MACD红柱、量能放大，且未持仓",
            })
            holding = True
            ever_buy = True
            last_buy_date = date

        elif sell_condition:
            signal_id = f"{code}_卖出_{date}"
            signals.append({
                "id": signal_id,
                "code": code,
                "type": "卖出",
                "date": date,
                "price": close,
                "trend": float(row["trend"]),
                "dif": float(row["dif"]),
                "dea": float(row["dea"]),
                "ma5": float(row["ma5"]),
                "ma10": float(row["ma10"]),
                "ma20": float(row["ma20"]),
                "ma60": float(row["ma60"]),
                "volume": volume,
                "reason": "趋势线跌破89，且收盘低于MA10或DIF低于DEA",
            })
            holding = False
            ever_sell = True
            last_sell_date = date

    return signals


# ===================== 去重与日志 =====================

def load_seen() -> dict:
    if not SEEN_FILE.exists():
        return {"sent": [], "updated_at": ""}

    try:
        data = json.loads(SEEN_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data.setdefault("sent", [])
            return data
    except Exception as e:
        log(f"读取去重文件失败，将重新初始化：{e}")

    return {"sent": [], "updated_at": ""}


def save_seen(data: dict) -> None:
    data["updated_at"] = now_cn().isoformat(timespec="seconds")
    tmp = SEEN_FILE.with_suffix(".tmp")
    tmp.write_text(
        json.dumps(data, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    tmp.replace(SEEN_FILE)


def append_signal_log(signals: list[dict]) -> None:
    lines = []
    for s in signals:
        lines.append(
            f"{now_cn().strftime('%Y-%m-%d %H:%M:%S')} | "
            f"{s['code']} | {s['type']} | {s['date']} | "
            f"价格 {s['price']:.2f} | 趋势 {s['trend']:.2f} | "
            f"原因：{s['reason']}"
        )

    with SIGNAL_LOG.open("a", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


# ===================== 钉钉推送 =====================

def dingtalk_sign(timestamp: str) -> str:
    import hmac
    import hashlib
    import base64
    import urllib.parse

    string_to_sign = f"{timestamp}\n{PUSH_SECRET}"
    hmac_code = hmac.new(
        PUSH_SECRET.encode("utf-8"),
        string_to_sign.encode("utf-8"),
        digestmod=hashlib.sha256,
    ).digest()

    return urllib.parse.quote_plus(base64.b64encode(hmac_code))


def send_dingtalk(text: str) -> None:
    if not PUSH_URL:
        raise RuntimeError("未配置 PUSH_URL，无法发送钉钉消息")

    url = PUSH_URL
    if PUSH_SECRET:
        timestamp = str(round(time.time() * 1000))
        sign = dingtalk_sign(timestamp)
        separator = "&" if "?" in url else "?"
        url = f"{url}{separator}timestamp={timestamp}&sign={sign}"

    payload = {
        "msgtype": "markdown",
        "markdown": {
            "title": "多空趋势买卖信号",
            "text": text,
        },
    }

    response = requests.post(
        url,
        json=payload,
        timeout=(10, 30),
    )

    try:
        result = response.json()
    except Exception:
        raise RuntimeError(f"钉钉返回非 JSON：HTTP {response.status_code}，{response.text[:500]}")

    if result.get("errcode") != 0:
        raise RuntimeError(
            f"钉钉推送失败：errcode={result.get('errcode')}，"
            f"errmsg={result.get('errmsg')}"
        )

    log("钉钉消息发送成功")


def build_message(signals: list[dict]) -> str:
    lines = [
        "# 多空趋势买卖信号",
        "",
        f"扫描时间：{now_cn().strftime('%Y-%m-%d %H:%M:%S')}",
        f"信号数量：{len(signals)}",
        "",
    ]

    for s in signals:
        lines.extend([
            f"### {s['code']} {s['type']}信号",
            f"- 触发日期：{s['date']}",
            f"- 收盘价：{s['price']:.2f}",
            f"- 趋势线：{s['trend']:.2f}",
            f"- DIF/DEA：{s['dif']:.3f}/{s['dea']:.3f}",
            f"- MA5/MA10/MA20/MA60："
            f"{s['ma5']:.2f}/{s['ma10']:.2f}/{s['ma20']:.2f}/{s['ma60']:.2f}",
            f"- 成交量：{s['volume']:.0f}",
            f"- 原因：{s['reason']}",
            "",
        ])

    text = "\n".join(lines)
    return text[:MAX_MESSAGE_CHARS]


# ===================== 主流程 =====================

def main() -> int:
    log("开始执行多空趋势买卖信号扫描")
    log(f"FORCE_RUN={FORCE_RUN}，MAX_DAY_LAG={MAX_DAY_LAG}")
    log(f"ONLY_CODES={sorted(ONLY_CODES) if ONLY_CODES else '全部股票'}")

    if not PUSH_URL:
        log("警告：未配置 PUSH_URL，只计算并记录，不推送钉钉")

    download_release()
    extract_zip()

    files = find_day_files()
    log(f"找到符合条件的日线文件：{len(files)} 个")

    if not files:
        raise RuntimeError("未找到任何 .day 文件，请检查 Release 压缩包目录结构")

    seen_data = load_seen()
    sent_set = set(seen_data.get("sent", []))

    new_signals = []
    skipped_old = 0
    error_count = 0

    for idx, path in enumerate(files, 1):
        code = code_from_path(path)

        try:
            df = read_day_file(path)
            if df.empty:
                continue

            last_date = df["date"].max()

            if not FORCE_RUN and not is_trade_date_recent(last_date):
                skipped_old += 1
                continue

            signals = detect_signals(code, df)

            for signal in signals:
                if signal["id"] not in sent_set:
                    new_signals.append(signal)

        except Exception as e:
            error_count += 1
            log(f"处理 {code} 失败：{type(e).__name__}: {e}")

        if idx % 500 == 0:
            log(f"已处理 {idx}/{len(files)}，新信号 {len(new_signals)} 个")

    log(
        f"扫描完成：文件 {len(files)}，跳过旧数据 {skipped_old}，"
        f"异常 {error_count}，新信号 {len(new_signals)}"
    )

    if not new_signals:
        log("没有新信号，不发送钉钉，也不更新去重文件")
        return 0

    # 先发送钉钉；发送成功后再写去重和日志
    if PUSH_URL:
        message = build_message(new_signals)
        send_dingtalk(message)
    else:
        log("未配置 PUSH_URL，跳过钉钉发送")

    append_signal_log(new_signals)

    for signal in new_signals:
        sent_set.add(signal["id"])

    # 保留最近 50000 个去重键，避免文件无限增长
    sent_list = list(sent_set)[-50000:]
    seen_data["sent"] = sent_list
    save_seen(seen_data)

    log(f"已保存 {len(new_signals)} 条新信号到日志和去重文件")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as e:
        log(f"任务失败：{type(e).__name__}: {e}")
        raise
