# -*- coding: utf-8 -*-
"""
通达信均线回踩选股 - 极速监控版
严格对齐公式：MA5/10/20/30/60 + 回踩 + 企稳 + KDJ + 量能 + 财务 + 换手
"""

import os
import sys
import re
import time
import json
import struct
import requests
import numpy as np
import pandas as pd
from datetime import datetime, time as dtime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

# ===================== 配置区 =====================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
IS_WINDOWS = sys.platform.startswith("win")

# 通达信安装目录，用于读取本地 .day 日线文件
TDX_DIR = os.getenv("TDX_DIR", r"D:\new_tdx" if IS_WINDOWS else os.path.join(BASE_DIR, "tdx_data"))
CACHE_DIR = os.getenv("CACHE_DIR", os.path.join(BASE_DIR, "cache"))
SIGNAL_LOG = os.getenv("SIGNAL_LOG", os.path.join(BASE_DIR, "均线回踩信号记录.txt"))
SEEN_FILE = os.getenv("SEEN_FILE", os.path.join(BASE_DIR, "seen_signals.json"))

# 钉钉推送（可选）
WEBHOOK = os.getenv("WEBHOOK", "")

# 开关
ALLOW_ONLINE_FALLBACK = os.getenv("ALLOW_ONLINE_FALLBACK", "false").lower() == "true"
ENABLE_FINANCIAL_FILTER = os.getenv("ENABLE_FINANCIAL", "true").lower() == "true"
ENABLE_TURNOVER_FILTER = os.getenv("ENABLE_TURNOVER", "true").lower() == "true"
SCAN_ONCE = os.getenv("SCAN_ONCE", "true").lower() == "true"
FORCE_TRADING = os.getenv("FORCE_TRADING", "false").lower() == "true"

# 策略参数（严格对应通达信公式）
MIN_PRICE = 2.0
FLASH_CRASH_DAYS = 15
FLASH_CRASH_LIMIT = 0.92

PULLBACK_DAYS = 8
PULLBACK_BAND_LOW = 0.96
PULLBACK_BAND_HIGH = 1.03

VOL_MA5 = 5
VOL_MA20 = 20
VOL_LOW_RATIO = 0.8
VOL_HIGH_RATIO = 2.5
VOL_RISE_RATIO = 1.05

KDJ_N = 9
KDJ_M1 = 3
KDJ_M2 = 3
KDJ_K_LOW = 45
KDJ_K_HIGH = 88

FILTER_N = 10  # FILTER(条件,10)

os.makedirs(CACHE_DIR, exist_ok=True)
HTTP = requests.Session()
HTTP.headers["User-Agent"] = "Mozilla/5.0"

# ===================== 工具函数 =====================
def safe_float(x, default=np.nan):
    try:
        if pd.isna(x):
            return default
        return float(x)
    except:
        return default

def now_str():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def is_trading_time():
    if FORCE_TRADING:
        return True
    now = datetime.now()
    if now.weekday() >= 5:
        return False
    t = now.time()
    return dtime(9,25) <= t <= dtime(11,30) or dtime(13,0) <= t <= dtime(15,0)

# ===================== 通达信本地日线读取 =====================
def tdx_day_dir(market: str) -> str:
    for p in [
        os.path.join(TDX_DIR, "vipdoc", market, "lday"),
        os.path.join(TDX_DIR, market, "lday"),
    ]:
        if os.path.isdir(p):
            return p
    return ""

def read_tdx_day(path: str, tail=120):
    """极速读取通达信 .day 文件，只取尾部 tail 根K线"""
    if not os.path.exists(path):
        return None
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            n = size // 32
            if n < 60:
                return None
            start = max(0, n - tail)
            f.seek(start * 32)
            buf = f.read((n - start) * 32)

        rows = []
        for i in range(0, len(buf), 32):
            rec = struct.unpack("<IIIIIfII", buf[i:i+32])
            date = rec[0]
            if date < 19900101:
                continue
            rows.append((
                date,
                rec[1] / 100.0,   # open
                rec[2] / 100.0,   # high
                rec[3] / 100.0,   # low
                rec[4] / 100.0,   # close
                rec[6],           # volume 手
            ))

        if len(rows) < 60:
            return None
        df = pd.DataFrame(rows, columns=["date","open","high","low","close","volume"])
        df["date"] = pd.to_datetime(df["date"].astype(str))
        return df.reset_index(drop=True)
    except:
        return None

# ===================== 股票池构建（本地扫描最快） =====================
def build_universe():
    codes = set()
    for market in ("sh", "sz"):
        folder = tdx_day_dir(market)
        if not folder:
            continue
        for fn in os.listdir(folder):
            if not fn.endswith(".day"):
                continue
            m = re.search(r"(\d{6})", fn)
            if not m:
                continue
            code = m.group(1)
            # 过滤主板/创业板/科创板，和通达信一致
            if code.startswith(("00","30","60","68")):
                codes.add(code)
    return sorted(codes)

# ===================== 批量腾讯行情（名称+换手+现价） =====================
def fetch_tencent_quotes(codes, workers=8):
    symbols = []
    for c in codes:
        pre = "sh" if c.startswith(("6","9")) else "sz"
        symbols.append(pre + c)

    chunks = [symbols[i:i+80] for i in range(0, len(symbols), 80)]
    result = {}

    def fetch(chunk):
        out = {}
        try:
            url = "https://qt.gtimg.cn/q=" + ",".join(chunk)
            r = HTTP.get(url, timeout=6, headers={"Referer":"https://gu.qq.com/"})
            r.encoding = "gbk"
            for line in r.text.strip().split(";"):
                if '="' not in line:
                    continue
                left, right = line.split('="', 1)
                code = left[-6:]
                parts = right.split('"',1)[0].split("~")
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
                        "vol": float(parts[6]),
                        "turnover": safe_float(parts[38]),
                    }
                except:
                    continue
        except:
            pass
        return out

    with ThreadPoolExecutor(max_workers=workers) as ex:
        for fut in as_completed([ex.submit(fetch, c) for c in chunks]):
            result.update(fut.result())
    return result

def merge_today_bar(df, quote):
    """把实时行情合并成今日K线，盘中监控用"""
    if not quote or df is None or df.empty:
        return df
    today = pd.Timestamp(datetime.now().date())
    p = quote
    if df["date"].iloc[-1].normalize() == today:
        idx = df.index[-1]
        df.loc[idx, "open"] = p["open"]
        df.loc[idx, "high"] = max(p["high"], p["price"])
        df.loc[idx, "low"] = min(p["low"], p["price"])
        df.loc[idx, "close"] = p["price"]
        df.loc[idx, "volume"] = p["vol"]
    else:
        df = pd.concat([df, pd.DataFrame([{
            "date": today,
            "open": p["open"],
            "high": p["high"],
            "low": p["low"],
            "close": p["price"],
            "volume": p["vol"],
        }])], ignore_index=True)
    return df

# ===================== 财务数据（批量缓存） =====================
def load_financial_map():
    """
    财务三条件：
    FINANCE(30) > 0  净利润
    FINANCE(34) > 0  每股净资产
    FINANCE(9) < 80  资产负债率
    这里使用本地缓存；如需自动拉取可接入东方财富批量接口
    """
    path = os.path.join(CACHE_DIR, "financial.csv")
    if not os.path.exists(path):
        return {}
    df = pd.read_csv(path, dtype={"code":str})
    mp = {}
    for r in df.to_dict("records"):
        code = str(r["code"]).zfill(6)
        mp[code] = {
            "net_profit": safe_float(r.get("net_profit")),
            "bps": safe_float(r.get("bps")),
            "debt_ratio": safe_float(r.get("debt_ratio")),
        }
    return mp

# ===================== 核心指标计算（NumPy 极速版） =====================
def np_ma(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full_like(x, np.nan)
    if len(x) < n:
        return out
    cs = np.cumsum(np.insert(x, 0, 0.0))
    out[n-1:] = (cs[n:] - cs[:-n]) / n
    return out

def tdx_sma_np(x: np.ndarray, n: int, m: int) -> np.ndarray:
    """通达信 SMA 递归计算"""
    out = np.full_like(x, np.nan)
    y = np.nan
    started = False
    for i, v in enumerate(x):
        if not np.isfinite(v):
            continue
        if not started:
            y = v
            started = True
        else:
            y = (m * v + (n - m) * y) / n
        out[i] = y
    return out

def calc_indicators_np(df: pd.DataFrame) -> dict:
    c = df["close"].to_numpy(dtype=np.float64)
    o = df["open"].to_numpy(dtype=np.float64)
    h = df["high"].to_numpy(dtype=np.float64)
    l = df["low"].to_numpy(dtype=np.float64)
    v = df["volume"].to_numpy(dtype=np.float64)

    ma5 = np_ma(c, 5)
    ma10 = np_ma(c, 10)
    ma20 = np_ma(c, 20)
    ma30 = np_ma(c, 30)
    ma60 = np_ma(c, 60)

    # KDJ
    low9 = pd.Series(l).rolling(KDJ_N, min_periods=KDJ_N).min().to_numpy()
    high9 = pd.Series(h).rolling(KDJ_N, min_periods=KDJ_N).max().to_numpy()
    denom = high9 - low9
    rsv = np.where(denom > 0, (c - low9) / denom * 100.0, np.nan)

    k = tdx_sma_np(rsv, KDJ_M1, 1)
    d = tdx_sma_np(k, KDJ_M2, 1)
    j = 3 * k - 2 * d

    vma5 = np_ma(v, VOL_MA5)
    vma20 = np_ma(v, VOL_MA20)

    return {
        "c": c, "o": o, "h": h, "l": l, "v": v,
        "ma5": ma5, "ma10": ma10, "ma20": ma20, "ma30": ma30, "ma60": ma60,
        "k": k, "d": d, "j": j,
        "vma5": vma5, "vma20": vma20,
    }

# ===================== 一级粗筛：只看最后一根，秒过滤 =====================
def fast_prefilter(ind: dict, i: int) -> bool:
    """
    快速淘汰95%的股票，只保留最后一根K线就明显符合的候选
    覆盖：趋势、多头、发散(部分)、企稳、乖离、量、KDJ
    """
    if i < 60:
        return False

    c = ind["c"][i]
    o = ind["o"][i]
    v = ind["v"][i]

    ma5 = ind["ma5"][i]
    ma10 = ind["ma10"][i]
    ma20 = ind["ma20"][i]
    ma30 = ind["ma30"][i]
    ma60 = ind["ma60"][i]

    # 前置：所有值必须有效
    if not np.isfinite(c) or not np.isfinite(ma60):
        return False

    # 价格、成交量基础
    if c <= MIN_PRICE or v <= 0:
        return False

    # 趋势：MA20>MA30>MA60 且 MA20、MA30 向上
    if not (ma20 > ma30 > ma60):
        return False
    if not (ma20 > ind["ma20"][i-1] and ma30 > ind["ma30"][i-1]):
        return False

    # 多头：MA5>=MA10*0.995, MA10>=MA20*0.995, MA20>MA30
    if not (ma5 >= ma10 * 0.995 and ma10 >= ma20 * 0.995 and ma20 > ma30):
        return False

    # 发散部分：C>MA5, MA5上拐, MA10上拐
    if not (c > ma5 and ma5 > ind["ma5"][i-1] and ma10 > ind["ma10"][i-1]):
        return False

    # 企稳：阳线、涨幅>1.5%、站上MA5/MA10/MA20
    prev_c = ind["c"][i-1]
    if not (c > o and c / prev_c > 1.015 and c > ma5 and c > ma10 and c > ma20):
        return False

    # 乖离：0 < (C-MA20)/MA20 < 0.10
    bias = (c - ma20) / ma20
    if not (0 < bias < 0.10):
        return False

    # 量能
    vma5 = ind["vma5"][i]
    vma20 = ind["vma20"][i]
    prev_v = ind["v"][i-1]
    if not np.isfinite(vma20):
        return False
    if not (v > vma5 * VOL_LOW_RATIO and v < vma20 * VOL_HIGH_RATIO and v / prev_v > VOL_RISE_RATIO):
        return False

    # KDJ：K>D, J上拐, 45<K<88
    k = ind["k"][i]
    d = ind["d"][i]
    j = ind["j"][i]
    if not (np.isfinite(k) and np.isfinite(d) and np.isfinite(j)):
        return False
    if not (k > d and j > ind["j"][i-1] and KDJ_K_LOW < k < KDJ_K_HIGH):
        return False

    return True

# ===================== 二级精筛：完整条件 + FILTER =====================
def full_check(ind: dict, name: str, financial: dict, turnover: float) -> tuple:
    """
    完整计算所有通达信条件，返回 (条件序列, 最后一根是否信号, 详情字典)
    """
    c = ind["c"]
    o = ind["o"]
    l = ind["l"]
    v = ind["v"]
    ma5, ma10, ma20, ma30, ma60 = ind["ma5"], ind["ma10"], ind["ma20"], ind["ma30"], ind["ma60"]
    k, d, j = ind["k"], ind["d"], ind["j"]

    n = len(c)
    last = n - 1

    # ---- 非ST ----
    not_st = not any(s in str(name) for s in ["ST", "*", "退"])
    if not not_st:
        return None, False, {"missing":["非ST"]}

    # ---- 财务 ----
    if ENABLE_FINANCIAL_FILTER:
        if not financial:
            return None, False, {"missing":["财务数据缺失"]}
        profit_ok = financial.get("net_profit", -1) > 0
        bps_ok = financial.get("bps", -1) > 0
        debt_ok = financial.get("debt_ratio", 999) < 80
        if not (profit_ok and bps_ok and debt_ok):
            return None, False, {"missing":["财务不达标"]}

    # ---- 换手率 ----
    if ENABLE_TURNOVER_FILTER:
        if not np.isfinite(turnover) or turnover >= 8:
            return None, False, {"missing":["换手率不达标"]}

    # ---- 无闪崩：近15日无单日跌幅超8% ----
    chg = c[1:] / c[:-1]
    crash = np.concatenate([[False], chg < FLASH_CRASH_LIMIT])
    # 滚动计数
    crash_count = pd.Series(crash).rolling(FLASH_CRASH_DAYS, min_periods=FLASH_CRASH_DAYS).sum().to_numpy()
    no_flash = (c > MIN_PRICE) & (v > 0) & (crash_count == 0)

    # ---- 趋势 ----
    trend = (
        (ma20 > ma30)
        & (ma30 > ma60)
        & (np.concatenate([[False], np.diff(ma20) > 0]))
        & (np.concatenate([[False], np.diff(ma30) > 0]))
    )

    # ---- 多头 ----
    bull = (ma5 >= ma10 * 0.995) & (ma10 >= ma20 * 0.995) & (ma20 > ma30)

    # ---- 紧凑 ----
    ma_max = np.max(np.stack([ma5, ma10, ma20]), axis=0)
    ma_min = np.min(np.stack([ma5, ma10, ma20]), axis=0)
    compact = (ma_max / ma_min) < 1.05

    # ---- 发散 ----
    ma5_up = np.concatenate([[False], np.diff(ma5) > 0])
    ma10_up = np.concatenate([[False], np.diff(ma10) > 0])
    diverge = (c > ma5) & ma5_up & ma10_up & (compact | (ma5 > ma10))

    # ---- 回踩：近8日低点触碰MA20或MA30的96%~103% ----
    touch20 = (l <= ma20 * PULLBACK_BAND_HIGH) & (l >= ma20 * PULLBACK_BAND_LOW)
    touch30 = (l <= ma30 * PULLBACK_BAND_HIGH) & (l >= ma30 * PULLBACK_BAND_LOW)
    touch_any = touch20 | touch30
    pb_count = pd.Series(touch_any).rolling(PULLBACK_DAYS, min_periods=1).sum().to_numpy()
    pullback = pb_count >= 1

    # ---- 企稳 ----
    stabilize = (
        (c > o)
        & (np.concatenate([[False], c[1:] / c[:-1] > 1.015]))
        & (c > ma5)
        & (c > ma10)
        & (c > ma20)
    )

    # ---- 乖离 ----
    bias = (c - ma20) / ma20
    bias_ok = (bias > 0) & (bias < 0.10)

    # ---- 量 ----
    vma5 = ind["vma5"]
    vma20 = ind["vma20"]
    vol_up = np.concatenate([[False], v[1:] / v[:-1] > VOL_RISE_RATIO])
    volume_ok = (v > vma5 * VOL_LOW_RATIO) & (v < vma20 * VOL_HIGH_RATIO) & vol_up

    # ---- KDJ ----
    j_up = np.concatenate([[False], np.diff(j) > 0])
    kdj_ok = (k > d) & j_up & (k > KDJ_K_LOW) & (k < KDJ_K_HIGH)

    # ---- 总条件 ----
    condition = (
        no_flash
        & trend
        & bull
        & diverge
        & pullback
        & stabilize
        & bias_ok
        & volume_ok
        & kdj_ok
    )

    # ---- FILTER(条件, 10) ----
    filtered = np.zeros_like(condition, dtype=bool)
    last_sig = -FILTER_N - 1
    for i in range(n):
        if condition[i] and (i - last_sig) > FILTER_N:
            filtered[i] = True
            last_sig = i

    # ---- 详情 ----
    detail = {
        "close": float(c[last]),
        "ma5": float(ma5[last]),
        "ma10": float(ma10[last]),
        "ma20": float(ma20[last]),
        "ma30": float(ma30[last]),
        "ma60": float(ma60[last]),
        "k": float(k[last]),
        "d": float(d[last]),
        "j": float(j[last]),
        "bias": float(bias[last] * 100),
        "turnover": float(turnover) if np.isfinite(turnover) else np.nan,
    }

    return condition, bool(filtered[last]), detail

# ===================== 去重与推送 =====================
def load_seen():
    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            return set(json.load(f))
    except:
        return set()

def save_seen(s):
    try:
        with open(SEEN_FILE, "w", encoding="utf-8") as f:
            json.dump(sorted(s), f, ensure_ascii=False, indent=2)
    except:
        pass

def send_ding(msg):
    if not WEBHOOK:
        return
    try:
        HTTP.post(WEBHOOK, json={"msgtype":"text","text":{"content":msg}}, timeout=8)
    except:
        pass

def write_log(code, name, date, price, detail):
    header = "时间|代码|名称|信号日期|价格|MA5|MA10|MA20|MA30|MA60|K|D|J|乖离%|换手%\n"
    if not os.path.exists(SIGNAL_LOG) or os.path.getsize(SIGNAL_LOG) == 0:
        with open(SIGNAL_LOG, "a", encoding="utf-8") as f:
            f.write(header)
    row = "|".join([
        now_str(), code, name, date, f"{price:.2f}",
        f"{detail['ma5']:.2f}", f"{detail['ma10']:.2f}", f"{detail['ma20']:.2f}",
        f"{detail['ma30']:.2f}", f"{detail['ma60']:.2f}",
        f"{detail['k']:.1f}", f"{detail['d']:.1f}", f"{detail['j']:.1f}",
        f"{detail['bias']:.2f}", f"{detail['turnover']:.2f}",
    ]) + "\n"
    with open(SIGNAL_LOG, "a", encoding="utf-8") as f:
        f.write(row)

# ===================== 主选股流程 =====================
def run_scan():
    t0 = time.time()
    seen = load_seen()

    print(f"[{now_str()}] 开始扫描...", flush=True)

    # 1. 构建股票池（本地扫描，毫秒级）
    codes = build_universe()
    print(f"股票池：{len(codes)} 只", flush=True)

    # 2. 批量拉取腾讯行情（名称、换手、现价）
    quotes = fetch_tencent_quotes(codes)
    print(f"行情获取：{len(quotes)} 只，耗时 {time.time()-t0:.2f}s", flush=True)

    # 3. 加载财务数据
    fin_map = load_financial_map() if ENABLE_FINANCIAL_FILTER else {}
    if ENABLE_FINANCIAL_FILTER:
        print(f"财务数据：{len(fin_map)} 只", flush=True)

    # 4. 逐只扫描
    signals = []
    scanned = 0
    passed_prefilter = 0

    for code in codes:
        try:
            market = "sh" if code.startswith(("6","9")) else "sz"
            day_path = os.path.join(tdx_day_dir(market), f"{market}{code}.day")

            # 读取本地日线
            df = read_tdx_day(day_path, tail=120)
            if df is None or len(df) < 60:
                continue

            # 合并实时行情
            q = quotes.get(code)
            if q:
                df = merge_today_bar(df, q)
                name = q["name"]
                turnover = q["turnover"]
            else:
                name = code
                turnover = np.nan

            # 计算指标
            ind = calc_indicators_np(df)
            last_i = len(df) - 1

            # 一级粗筛
            if not fast_prefilter(ind, last_i):
                continue
            passed_prefilter += 1

            # 二级精筛（只有粗筛通过才会走到这里）
            fin_row = fin_map.get(code, {})
            _, is_signal, detail = full_check(ind, name, fin_row, turnover)

            if not is_signal:
                continue

            signal_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
            price = detail["close"]
            key = f"{code}|{signal_date}"

            if key in seen:
                continue

            seen.add(key)
            signals.append((code, name, signal_date, price, detail))
            write_log(code, name, signal_date, price, detail)

            # 实时推送
            msg = (
                f"【均线回踩买入信号】\n"
                f"代码：{code}  名称：{name}\n"
                f"日期：{signal_date}  价格：{price:.2f}\n"
                f"MA20：{detail['ma20']:.2f}  乖离：{detail['bias']:.2f}%\n"
                f"KDJ：K={detail['k']:.1f} D={detail['d']:.1f} J={detail['j']:.1f}\n"
                f"换手：{detail['turnover']:.2f}%"
            )
            print(msg, flush=True)
            send_ding(msg)

        except Exception as e:
            continue
        finally:
            scanned += 1
            if scanned % 1000 == 0:
                print(f"进度 {scanned}/{len(codes)}，粗筛通过 {passed_prefilter}，信号 {len(signals)}", flush=True)

    save_seen(seen)
    print(
        f"扫描完成：共 {len(codes)} 只，粗筛通过 {passed_prefilter} 只，"
        f"最终信号 {len(signals)} 只，总耗时 {time.time()-t0:.2f}s",
        flush=True
    )
    return signals

if __name__ == "__main__":
    if SCAN_ONCE:
        run_scan()
    else:
        # 循环监控模式
        while True:
            if is_trading_time():
                run_scan()
            time.sleep(60)
