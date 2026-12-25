# -*- coding: utf-8 -*-
import os
import json
import time
import glob
import struct
import zipfile
import shutil
import requests
import numpy as np
import pandas as pd
from datetime import datetime, timedelta

TDX_DIR = os.path.join(os.getcwd(), "tdx_data")
UPDATE_TMP = os.path.join(os.getcwd(), "update_tmp")
SEEN_FILE = os.path.join(os.getcwd(), "seen_ids_all.json")
SIGNAL_LOG = os.path.join(os.getcwd(), "信号记录.txt")

os.makedirs(TDX_DIR, exist_ok=True)
os.makedirs(UPDATE_TMP, exist_ok=True)

# GitHub Variables：
# TDX_DATA_SOURCE=release
# TDX_RELEASE_URL=https://github.com/634260840/job-monitor/releases/download/tdx-data/hsjday.zip
#
# 每天更新的压缩包不要配置固定 TDX_SHA256。
# 如需校验，可改为上传固定文件大小或另行使用 manifest。
TDX_DATA_SOURCE = os.environ.get("TDX_DATA_SOURCE", "tdx").strip().lower()
TDX_RELEASE_URL = os.environ.get(
    "TDX_RELEASE_URL",
    "https://data.tdx.com.cn/vipdoc/hsjday.zip",
).strip()
TDX_SHA256 = os.environ.get("TDX_SHA256", "").strip().lower()

PUSH_TYPE = os.environ.get("PUSH_TYPE", "dingtalk")
PUSH_URL = os.environ.get("PUSH_URL", "")
PUSH_SECRET = os.environ.get("PUSH_SECRET", "")

SEEN_DAYS = int(os.environ.get("SEEN_DAYS", "30"))
MAX_DAY_LAG = int(os.environ.get("MAX_DAY_LAG", "30"))
FORCE_RUN = os.environ.get("FORCE_RUN", "false").strip().lower() in ("1", "true", "yes", "on")
ONLY_CODES = {
    x.strip()
    for x in os.environ.get("ONLY_CODES", "").split(",")
    if x.strip()
}

DOWNLOAD_RETRY = int(os.environ.get("DOWNLOAD_RETRY", "5"))
DOWNLOAD_TIMEOUT = int(os.environ.get("DOWNLOAD_TIMEOUT", "600"))
CHUNK_SIZE = 1024 * 1024

HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
}


def is_main_board(code):
    return (
        code.startswith(("600", "601", "603", "605"))
        or code.startswith(("000", "001", "002", "003"))
    )


def is_recent(df, max_age_days=MAX_DAY_LAG):
    if df is None or df.empty:
        return False
    last_date = pd.Timestamp(df["date"].iloc[-1]).normalize()
    today = pd.Timestamp(datetime.now().date())
    return (today - last_date).days <= max_age_days


def calculate_sha256(path):
    import hashlib

    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def remove_file_safe(path):
    try:
        if os.path.exists(path):
            os.remove(path)
            print(f"已删除损坏文件：{path}", flush=True)
    except Exception as e:
        print(f"删除文件失败：{type(e).__name__}: {e}", flush=True)


def download_with_resume(url, dest):
    """
    下载文件，支持断点续传和重试。

    重要规则：
    1. HTTP 416 表示本地文件范围无效，删除后重新下载。
    2. SHA256 不匹配时，删除损坏文件，下一轮从头下载。
    3. ZIP 无法打开时，删除损坏文件，下一轮从头下载。
    4. 每天更新的文件不建议使用固定 SHA256。
    """
    last_error = None

    for attempt in range(1, DOWNLOAD_RETRY + 1):
        try:
            existing_size = os.path.getsize(dest) if os.path.exists(dest) else 0
            headers = dict(HEADERS)

            if existing_size > 0:
                headers["Range"] = f"bytes={existing_size}-"

            print(
                f"下载第 {attempt}/{DOWNLOAD_RETRY} 次：{url}，"
                f"本地已有 {existing_size} 字节",
                flush=True,
            )

            with requests.get(
                url,
                stream=True,
                timeout=(30, DOWNLOAD_TIMEOUT),
                headers=headers,
                allow_redirects=True,
            ) as r:
                if r.status_code == 416:
                    remove_file_safe(dest)
                    raise RuntimeError(
                        "HTTP 416：本地文件范围超过远端文件大小，已删除并准备重新下载"
                    )

                # 服务器不支持续传，重新下载。
                if existing_size > 0 and r.status_code == 200:
                    existing_size = 0
                    mode = "wb"
                elif r.status_code == 206:
                    mode = "ab"
                elif r.status_code == 200:
                    mode = "wb"
                else:
                    raise RuntimeError(f"HTTP {r.status_code}")

                r.raise_for_status()

                total = r.headers.get("Content-Length")
                total = int(total) if total else None

                with open(dest, mode) as f:
                    downloaded = existing_size
                    last_print = time.time()

                    for chunk in r.iter_content(chunk_size=CHUNK_SIZE):
                        if not chunk:
                            continue
                        f.write(chunk)
                        downloaded += len(chunk)

                        if time.time() - last_print >= 10:
                            if total:
                                pct = downloaded * 100 / total
                                print(
                                    f"已下载 {downloaded / 1024 / 1024:.1f} MB，"
                                    f"{pct:.1f}%",
                                    flush=True,
                                )
                            else:
                                print(
                                    f"已下载 {downloaded / 1024 / 1024:.1f} MB",
                                    flush=True,
                                )
                            last_print = time.time()

            # 先验证 ZIP 完整性。
            try:
                with zipfile.ZipFile(dest, "r") as z:
                    bad = z.testzip()
                    if bad:
                        raise RuntimeError(f"ZIP 损坏，首个损坏文件：{bad}")
            except Exception as e:
                remove_file_safe(dest)
                raise RuntimeError(f"ZIP 完整性校验失败：{e}")

            # 只有显式配置 TDX_SHA256 时才校验。
            # 每日更新的压缩包建议清空 TDX_SHA256。
            if TDX_SHA256:
                actual = calculate_sha256(dest)
                if actual.lower() != TDX_SHA256:
                    remove_file_safe(dest)
                    raise RuntimeError(
                        "SHA256 校验失败，已删除损坏文件。\n"
                        f"期望：{TDX_SHA256}\n"
                        f"实际：{actual}"
                    )
                print("SHA256 校验通过", flush=True)
            else:
                print("未配置固定 SHA256，跳过哈希校验；ZIP 完整性已通过", flush=True)

            print("下载完成", flush=True)
            return

        except Exception as e:
            last_error = e
            print(f"下载失败：{type(e).__name__}: {e}", flush=True)

            if attempt < DOWNLOAD_RETRY:
                wait = min(30, 2 ** attempt)
                print(f"{wait} 秒后重试", flush=True)
                time.sleep(wait)

    raise RuntimeError(f"下载失败，已重试 {DOWNLOAD_RETRY} 次：{last_error}")


def download_and_unzip():
    zip_path = os.path.join(UPDATE_TMP, "hsjday.zip")

    # 每次运行前删除可能残留的损坏文件，避免错误续传。
    # 如果你确认本地缓存有效，可注释下面两行。
    if os.path.exists(zip_path):
        remove_file_safe(zip_path)

    download_with_resume(TDX_RELEASE_URL, zip_path)

    print("解压...", flush=True)
    count = 0

    with zipfile.ZipFile(zip_path, "r") as z:
        bad = z.testzip()
        if bad:
            raise RuntimeError(f"ZIP 解压前校验失败：{bad}")

        for name in z.namelist():
            if not name.lower().endswith(".day"):
                continue

            base = os.path.basename(name)
            base_low = base.lower()

            if base_low.startswith("sh"):
                dest_dir = os.path.join(TDX_DIR, "sh", "lday")
            elif base_low.startswith("sz"):
                dest_dir = os.path.join(TDX_DIR, "sz", "lday")
            elif base_low.startswith("bj"):
                continue
            else:
                continue

            os.makedirs(dest_dir, exist_ok=True)
            dest_path = os.path.join(dest_dir, base)

            tmp_path = dest_path + ".tmp"
            with z.open(name) as src, open(tmp_path, "wb") as dst:
                shutil.copyfileobj(src, dst, length=1024 * 1024)

            os.replace(tmp_path, dest_path)
            count += 1

    if count == 0:
        raise RuntimeError("压缩包中没有找到 sh/sz 的 .day 文件")

    print("解压完成:", count, flush=True)


def read_tdx_day(path, tail=None):
    """
    tail=None：读取全部历史，用于完整状态锁。
    若指定 tail，则只读取最近 tail 根。
    """
    if not os.path.exists(path):
        return None

    with open(path, "rb") as f:
        buf = f.read()

    n = len(buf) // 32
    if n < 80:
        return None

    start = 0 if tail is None else max(0, n - tail)
    data = []

    for i in range(start, n):
        rec = struct.unpack("<IIIIIfII", buf[i * 32:(i + 1) * 32])
        date = rec[0]

        if date < 19900101:
            continue

        data.append((
            date,
            rec[1] / 100.0,
            rec[2] / 100.0,
            rec[3] / 100.0,
            rec[4] / 100.0,
            rec[6],
        ))

    if len(data) < 80:
        return None

    df = pd.DataFrame(
        data,
        columns=["date", "open", "high", "low", "close", "volume"],
    )
    df["date"] = pd.to_datetime(df["date"].astype(str))
    return df.reset_index(drop=True)


def tdx_sma(s, n, m):
    out = []
    y = None

    for x in s:
        if pd.isna(x):
            out.append(np.nan)
            continue

        y = x if y is None else (m * x + (n - m) * y) / n
        out.append(y)

    return pd.Series(out, index=s.index)


def tdx_ema(s, n):
    out = []
    y = None

    for x in s:
        if pd.isna(x):
            out.append(np.nan)
            continue

        y = x if y is None else (2 * x + (n - 1) * y) / (n + 1)
        out.append(y)

    return pd.Series(out, index=s.index)


def calc_signal(df):
    """
    返回：
      买：最后一根 K 线为最终买入
      卖：最后一根 K 线为最终卖出
      None：无最终信号
    """
    if df is None or len(df) < 80:
        return None

    c = df["close"]
    h = df["high"]
    l = df["low"]
    o = df["open"]
    v = df["volume"]
    prev_c = c.shift(1)

    H1 = pd.concat([prev_c, h], axis=1).max(axis=1)
    L1 = pd.concat([prev_c, l], axis=1).min(axis=1)
    P1 = H1 - L1

    阻力 = L1 + P1 * 7 / 8
    支撑 = L1 + P1 * 0.5 / 8
    中线 = (支撑 + 阻力) / 2

    llv = l.rolling(55, min_periods=55).min()
    hhv = h.rolling(55, min_periods=55).max()
    rsv = (c - llv) / (hhv - llv).clip(lower=0.0001) * 100

    s5 = tdx_sma(rsv, 5, 1)
    s3 = tdx_sma(s5, 3, 1)
    v11 = 3 * s5 - 2 * s3
    趋势线 = tdx_ema(v11, 3)

    ma5 = c.rolling(5, min_periods=5).mean()
    ma10 = c.rolling(10, min_periods=10).mean()
    ma20 = c.rolling(20, min_periods=20).mean()
    ma60 = c.rolling(60, min_periods=60).mean()
    ema13 = tdx_ema(c, 13)

    均线站稳 = (
        (c > ma20)
        & (c > ma60)
        & (c > ema13)
        & (ma20 > ma20.shift(1))
        & (ma60 >= ma60.shift(1))
    )

    短多 = (ma5 > ma10) & (ma10 >= ma10.shift(1))

    diff = tdx_ema(c, 12) - tdx_ema(c, 26)
    dea = tdx_ema(diff, 9)
    macd多头 = (diff > dea) & (diff > diff.shift(1))

    防追高 = (
        ((c - ma20) / ma20 * 100 < 9)
        & ((c - ma60) / ma60 * 100 < 18)
    )

    量价 = (
        (c > o)
        & (c / c.shift(1) > 1.01)
        & (v > v.rolling(5, min_periods=5).mean() * 0.8)
    )

    波浪峰 = (c - ema13) / ema13 * 100
    动能红 = (波浪峰 > 0) & (波浪峰 > 波浪峰.shift(1))

    低位上穿 = (
        (趋势线.shift(1) < 11)
        & (趋势线 >= 11)
    )

    买入原始 = (
        低位上穿
        & 均线站稳
        & 短多
        & macd多头
        & 防追高
        & 量价
        & 动能红
        & (c >= 中线)
    )

    高位区 = (趋势线 > 89) & (c > 中线)
    卖出原始 = (
        (趋势线.shift(1) >= 89)
        & (趋势线 < 89)
        & 高位区
        & ((c < ma10) | (diff < dea))
    )

    ever_buy = False
    ever_sell = False
    last_buy = -10**18
    last_sell = -10**18

    final_buy = False
    final_sell = False
    prev_hold = False

    buy_values = 买入原始.fillna(False).to_numpy()
    sell_values = 卖出原始.fillna(False).to_numpy()

    for i in range(len(df)):
        br = bool(buy_values[i])
        sr = bool(sell_values[i])

        if br:
            ever_buy = True
            last_buy = i

        if sr:
            ever_sell = True
            last_sell = i

        hold = ever_buy and (
            (not ever_sell) or (last_buy < last_sell)
        )

        if i == len(df) - 1:
            final_buy = br and not prev_hold
            final_sell = sr and prev_hold

        prev_hold = hold

    if final_buy:
        return "买"
    if final_sell:
        return "卖"
    return None


def dingtalk_sign(timestamp_ms, secret):
    import hmac
    import hashlib
    import base64
    import urllib.parse

    string_to_sign = f"{timestamp_ms}\n{secret}"
    hmac_code = hmac.new(
        secret.encode("utf-8"),
        string_to_sign.encode("utf-8"),
        digestmod=hashlib.sha256,
    ).digest()

    return urllib.parse.quote_plus(base64.b64encode(hmac_code))


def send_push(msg):
    print("推送:", msg, flush=True)

    if not PUSH_URL:
        print("未配置 PUSH_URL，只写入本地日志", flush=True)
        return False

    url = PUSH_URL

    try:
        if PUSH_SECRET:
            timestamp_ms = str(int(time.time() * 1000))
            sign = dingtalk_sign(timestamp_ms, PUSH_SECRET)
            sep = "&" if "?" in url else "?"
            url = f"{url}{sep}timestamp={timestamp_ms}&sign={sign}"

        payload = {
            "msgtype": "text",
            "text": {"content": msg},
        }

        response = requests.post(
            url,
            json=payload,
            timeout=20,
        )

        print("推送返回:", response.status_code, response.text, flush=True)

        if response.status_code != 200:
            return False

        try:
            result = response.json()
        except Exception:
            return False

        if result.get("errcode", 0) != 0:
            print("钉钉返回错误:", result, flush=True)
            return False

        return True

    except Exception as e:
        print("推送失败:", type(e).__name__, e, flush=True)
        return False


def load_seen():
    if not os.path.exists(SEEN_FILE):
        return {}

    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)

        if isinstance(data, dict):
            return data

        if isinstance(data, list):
            return {item: time.time() for item in data if isinstance(item, str)}

        return {}
    except Exception as e:
        print("读取去重文件失败，将使用空状态:", e, flush=True)
        return {}


def save_seen(seen):
    tmp_path = SEEN_FILE + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(seen, f, ensure_ascii=False, indent=2)
    os.replace(tmp_path, SEEN_FILE)


def append_signal_log(hits):
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    with open(SIGNAL_LOG, "a", encoding="utf-8") as f:
        for _, msg in hits:
            f.write(f"{now} | {msg}\n")


def scan_stocks():
    seen = load_seen()
    now_ts = time.time()
    cutoff = now_ts - SEEN_DAYS * 86400

    seen = {
        k: v
        for k, v in seen.items()
        if isinstance(v, (int, float)) and v >= cutoff
    }

    hits = []

    for market in ("sh", "sz"):
        folder = os.path.join(TDX_DIR, market, "lday")
        if not os.path.isdir(folder):
            print(f"目录不存在：{folder}", flush=True)
            continue

        files = glob.glob(os.path.join(folder, "*.day"))
        print(f"{market} 日线文件数：{len(files)}", flush=True)

        for path in files:
            code = os.path.basename(path)[2:8]

            if ONLY_CODES and code not in ONLY_CODES:
                continue

            if not is_main_board(code):
                continue

            df = read_tdx_day(path, tail=None)
            if df is None:
                continue

            if not FORCE_RUN and not is_recent(df, MAX_DAY_LAG):
                continue

            sig = calc_signal(df)
            if not sig:
                continue

            trigger_date = pd.Timestamp(df["date"].iloc[-1]).strftime("%Y-%m-%d")
            price = float(df["close"].iloc[-1])

            key = f"{code}_{sig}_{trigger_date}"

            if key in seen:
                continue

            msg = (
                f"{code} {'买入' if sig == '买' else '卖出'}信号 "
                f"现价 {price:.2f} 日期 {trigger_date}"
            )

            hits.append((key, msg, sig, trigger_date, price))

    return seen, hits


def main():
    try:
        print(f"数据源：{TDX_DATA_SOURCE}", flush=True)
        print(f"下载地址：{TDX_RELEASE_URL}", flush=True)
        print(f"最大数据延迟：{MAX_DAY_LAG} 天", flush=True)
        print(f"FORCE_RUN：{FORCE_RUN}", flush=True)

        download_and_unzip()

        seen, hits = scan_stocks()

        if not hits:
            print("无新信号", flush=True)
            return

        summary = f"今日触发 {len(hits)} 个信号:\n"
        summary += "\n".join(item[1] for item in hits)

        success = send_push(summary)

        if not success:
            print("钉钉推送失败，本次不保存去重状态和信号日志", flush=True)
            raise RuntimeError("钉钉推送失败，等待下一轮重试")

        for key, _, _, _, _ in hits:
            seen[key] = time.time()

        save_seen(seen)
        append_signal_log([(key, msg) for key, msg, _, _, _ in hits])

        print(f"处理完成，新增信号 {len(hits)} 个", flush=True)

    except Exception as e:
        print(f"运行失败：{type(e).__name__}: {e}", flush=True)
        raise


if __name__ == "__main__":
    main()
