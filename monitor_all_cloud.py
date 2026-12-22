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

VIPDATA_ZIP = "https://data.tdx.com.cn/vipdoc/hsjday.zip"

PUSH_TYPE = os.environ.get("PUSH_TYPE", "dingtalk")
PUSH_URL = os.environ.get("PUSH_URL", "")

SEEN_DAYS = 30


def is_main_board(code):
    return (
        code.startswith(("600", "601", "603", "605"))
        or code.startswith(("000", "001", "002", "003"))
    )


def is_recent(df, max_age_days=30):
    if df is None or df.empty:
        return False
    last_date = pd.Timestamp(df["date"].iloc[-1]).normalize()
    today = pd.Timestamp(datetime.now().date())
    return (today - last_date).days <= max_age_days


def download_and_unzip():
    zip_path = os.path.join(UPDATE_TMP, "hsjday.zip")
    print("下载日线:", VIPDATA_ZIP, flush=True)
    with requests.get(VIPDATA_ZIP, stream=True, timeout=300, headers={"User-Agent": "Mozilla/5.0"}) as r:
        r.raise_for_status()
        with open(zip_path, "wb") as f:
            for chunk in r.iter_content(1024 * 64):
                if chunk:
                    f.write(chunk)

    print("解压...", flush=True)
    count = 0
    with zipfile.ZipFile(zip_path, "r") as z:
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
            with z.open(name) as src, open(os.path.join(dest_dir, base), "wb") as dst:
                shutil.copyfileobj(src, dst)
            count += 1
    print("解压完成:", count, flush=True)


def read_tdx_day(path, tail=250):
    if not os.path.exists(path):
        return None
    with open(path, "rb") as f:
        buf = f.read()
    n = len(buf) // 32
    if n < 80:
        return None
    start = max(0, n - tail)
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
    df = pd.DataFrame(data, columns=["date", "open", "high", "low", "close", "volume"])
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
        (c > ma20) & (c > ma60) & (c > ema13)
        & (ma20 > ma20.shift(1))
        & (ma60 >= ma60.shift(1))
    )
    短多 = (ma5 > ma10) & (ma10 >= ma10.shift(1))

    diff = tdx_ema(c, 12) - tdx_ema(c, 26)
    dea = tdx_ema(diff, 9)
    macd多头 = (diff > dea) & (diff > diff.shift(1))

    防追高 = ((c - ma20) / ma20 * 100 < 9) & ((c - ma60) / ma60 * 100 < 18)
    量价 = (c > o) & (c / c.shift(1) > 1.01) & (v > v.rolling(5, min_periods=5).mean() * 0.8)

    波浪峰 = (c - ema13) / ema13 * 100
    动能红 = (波浪峰 > 0) & (波浪峰 > 波浪峰.shift(1))

    低位上穿 = (趋势线.shift(1) < 11) & (趋势线 > 11)

    买入原始 = (
        低位上穿 & 均线站稳 & 短多 & macd多头
        & 防追高 & 量价 & 动能红 & (c >= 中线)
    )

    卖出原始 = (
        (趋势线.shift(1) > 89) & (趋势线 < 89)
        & (c > 中线) & ((c < ma10) | (diff < dea))
    )

    ever_buy = False
    ever_sell = False
    last_buy = -10**9
    last_sell = -10**9
    prev_hold = False
    final_buy = False
    final_sell = False

    for i in range(len(df)):
        br = bool(买入原始.iloc[i])
        sr = bool(卖出原始.iloc[i])
        if br:
            ever_buy = True
            last_buy = i
        if sr:
            ever_sell = True
            last_sell = i
        hold = ever_buy and ((not ever_sell) or (last_buy < last_sell))
        fb = br and (not prev_hold)
        fs = sr and prev_hold
        if i == len(df) - 1:
            final_buy = fb
            final_sell = fs
        prev_hold = hold

    if final_buy:
        return "买"
    if final_sell:
        return "卖"
    return None


def send_push(msg):
    print("推送:", msg, flush=True)
    if not PUSH_URL:
        print("未配置 PUSH_URL", flush=True)
        return
    try:
        payload = {"msgtype": "text", "text": {"content": msg}}
        r = requests.post(PUSH_URL, json=payload, timeout=10)
        print("推送返回:", r.status_code, r.text, flush=True)
    except Exception as e:
        print("推送失败:", e, flush=True)


def load_seen():
    if os.path.exists(SEEN_FILE):
        try:
            with open(SEEN_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            return {}
    return {}


def save_seen(seen):
    with open(SEEN_FILE, "w", encoding="utf-8") as f:
        json.dump(seen, f, ensure_ascii=False, indent=2)


def main():
    download_and_unzip()

    seen = load_seen()
    now_ts = time.time()
    cutoff = now_ts - SEEN_DAYS * 86400
    seen = {k: v for k, v in seen.items() if v >= cutoff}

    hits = []
    for market in ("sh", "sz"):
        folder = os.path.join(TDX_DIR, market, "lday")
        if not os.path.isdir(folder):
            continue
        for path in glob.glob(os.path.join(folder, "*.day")):
            code = os.path.basename(path)[2:8]
            if not is_main_board(code):
                continue
            df = read_tdx_day(path)
            if df is None or not is_recent(df, 30):
                continue
            sig = calc_signal(df)
            if not sig:
                continue

            trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
            price = float(df["close"].iloc[-1])
            key = f"{code}_{sig}_{trigger_date}"
            if key in seen:
                continue

            seen[key] = now_ts
            msg = f"{code} {'买入' if sig == '买' else '卖出'}信号 现价 {price:.2f} 日期 {trigger_date}"
            hits.append((key, msg))

    if hits:
        summary = f"今日触发 {len(hits)} 个信号:\n" + "\n".join(m for _, m in hits)
        send_push(summary)
        save_seen(seen)
        with open(SIGNAL_LOG, "a", encoding="utf-8") as f:
            for _, msg in hits:
                f.write(f"{datetime.now():%Y-%m-%d %H:%M:%S} | {msg}\n")
    else:
        print("无新信号", flush=True)


if __name__ == "__main__":
    main()
