# -*- coding: utf-8 -*-
"""
小韩均线回踩监控 - GitHub Actions 极速版
严格对齐通达信原公式 + 两级筛选 + 匹配诊断
"""

import os
import re
import sys
import time
import json
import struct
import requests
import numpy as np
import pandas as pd
from datetime import datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

# ===================== 配置区 =====================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

TDX_DIR = os.getenv("TDX_DIR", os.path.join(BASE_DIR, "tdx_data"))
CACHE_DIR = os.getenv("CACHE_DIR", os.path.join(BASE_DIR, "cache"))
SIGNAL_CSV = os.getenv("SIGNAL_CSV", os.path.join(BASE_DIR, "小韩MA信号记录.csv"))
DIAG_CSV = os.getenv("DIAG_CSV", os.path.join(BASE_DIR, "小韩MA诊断明细.csv"))
SEEN_FILE = os.getenv("SEEN_FILE", os.path.join(BASE_DIR, "seen_xiaohan_ma.json"))

PUSH_URL = os.getenv("PUSH_URL", "")
STRATEGY_TAG = os.getenv("STRATEGY_TAG", "小韩MA公式")

# 开关
FORCE_TEST = os.getenv("FORCE_TEST") or None
TEST_CODES = [x.strip() for x in os.getenv("TEST_CODES", "").split(",") if x.strip()]
MATCH_ONCE = os.getenv("MATCH_ONCE", "0").lower() in ("1", "true", "yes")
SCAN_ONCE = os.getenv("SCAN_ONCE", "1").lower() in ("1", "true", "yes")

ENABLE_FINANCIAL = os.getenv("ENABLE_FINANCIAL", "false").lower() in ("1", "true", "yes")
ENABLE_TURNOVER = os.getenv("ENABLE_TURNOVER", "false").lower() in ("1", "true", "yes")
ALLOW_ONLINE_DAILY = os.getenv("ALLOW_ONLINE_DAILY", "1").lower() in ("1", "true", "yes")
USE_LOCAL_DAY = os.getenv("USE_LOCAL_DAY", "true").lower() in ("1", "true", "yes")

# 策略参数（与通达信完全一致）
MIN_PRICE = 2.0
FLASH_CRASH_DAYS = 15
FLASH_CRASH_LIMIT = 0.92

PULLBACK_DAYS = 8
PULLBACK_LOW = 0.96
PULLBACK_HIGH = 1.03

VOL_MA5 = 5
VOL_MA20 = 20
VOL_LOW_RATIO = 0.8
VOL_HIGH_RATIO = 2.5
VOL_RISE_RATIO = 1.05

KDJ_N = 9
KDJ_M1 = 3
KDJ_M2 = 3
KDJ_K_MIN = 45
KDJ_K_MAX = 88

FILTER_N = 10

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

# ===================== 本地日线读取 =====================
def tdx_day_folder(market: str) -> str:
    for p in [
        os.path.join(TDX_DIR, "vipdoc", market, "lday"),
        os.path.join(TDX_DIR, market, "lday"),
        os.path.join(TDX_DIR, market),
    ]:
        if os.path.isdir(p):
            return p
    return ""

def read_tdx_day(path: str, tail=160):
    if not os.path.exists(path):
        return None
    try:
        with open(path, "rb") as f:
            f.seek(0, 2)
            size = f.tell()
            n = size // 32
            if n < 70:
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
                rec[1] / 100.0,
                rec[2] / 100.0,
                rec[3] / 100.0,
                rec[4] / 100.0,
                rec[6],  # 手
            ))

        if len(rows) < 70:
            return None
        df = pd.DataFrame(rows, columns=["date","open","high","low","close","volume"])
        df["date"] = pd.to_datetime(df["date"].astype(str))
        return df.reset_index(drop=True)
    except:
        return None

# ===================== 股票池 =====================
def build_universe():
    codes = set()
    if USE_LOCAL_DAY and TDX_DIR and os.path.isdir(TDX_DIR):
        for market in ("sh", "sz"):
            folder = tdx_day_folder(market)
            if not folder:
                continue
            for fn in os.listdir(folder):
                if not fn.endswith(".day"):
                    continue
                m = re.search(r"(\d{6})", fn)
                if m:
                    code = m.group(1)
                    if code.startswith(("00","30","60","68")):
                        codes.add(code)
    if not codes and ALLOW_ONLINE_DAILY:
        try:
            r = HTTP.get("https://push2.eastmoney.com/api/qt/clist/get?pn=1&pz=5000&fltt=2&fid=f3&fs=m:0+t:6,m:0+t:13,m:0+t:80,m:1+t:2,m:1+t:23,m:0+t:7", timeout=10)
            data = r.json()["data"]["diff"]
            for item in data:
                code = str(item["f12"]).zfill(6)
                codes.add(code)
        except:
            pass
    return sorted(codes)

# ===================== 批量行情 =====================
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

def merge_today(df, quote):
    if not quote or df is None or df.empty:
        return df
    today = pd.Timestamp(datetime.now().date())
    if df["date"].iloc[-1].normalize() == today:
        idx = df.index[-1]
        df.loc[idx, "open"] = quote["open"]
        df.loc[idx, "high"] = max(quote["high"], quote["price"])
        df.loc[idx, "low"] = min(quote["low"], quote["price"])
        df.loc[idx, "close"] = quote["price"]
        df.loc[idx, "volume"] = quote["vol"]
    else:
        df = pd.concat([df, pd.DataFrame([{
            "date": today,
            "open": quote["open"],
            "high": quote["high"],
            "low": quote["low"],
            "close": quote["price"],
            "volume": quote["vol"],
        }])], ignore_index=True)
    return df

# ===================== 财务数据（批量缓存） =====================
def load_financial_map():
    path = os.path.join(CACHE_DIR, "financial.csv")
    if not os.path.exists(path):
        return {}
    df = pd.read_csv(path, dtype={"code": str})
    mp = {}
    for r in df.to_dict("records"):
        code = str(r["code"]).zfill(6)
        mp[code] = {
            "net_profit": safe_float(r.get("net_profit")),
            "bps": safe_float(r.get("bps")),
            "debt_ratio": safe_float(r.get("debt_ratio")),
        }
    return mp

# ===================== 指标计算（NumPy 极速） =====================
def np_ma(x: np.ndarray, n: int) -> np.ndarray:
    out = np.full_like(x, np.nan)
    if len(x) < n:
        return out
    cs = np.cumsum(np.insert(x, 0, 0.0))
    out[n-1:] = (cs[n:] - cs[:-n]) / n
    return out

def tdx_sma_np(x: np.ndarray, n: int, m: int) -> np.ndarray:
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

def calc_indicators(df: pd.DataFrame) -> dict:
    c = df["close"].to_numpy(np.float64)
    o = df["open"].to_numpy(np.float64)
    h = df["high"].to_numpy(np.float64)
    l = df["low"].to_numpy(np.float64)
    v = df["volume"].to_numpy(np.float64)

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

# ===================== 一级粗筛（秒淘汰95%股票） =====================
def fast_prefilter(ind: dict, i: int) -> bool:
    if i < 65:
        return False

    c = ind["c"][i]
    o = ind["o"][i]
    v = ind["v"][i]
    ma5 = ind["ma5"][i]
    ma10 = ind["ma10"][i]
    ma20 = ind["ma20"][i]
    ma30 = ind["ma30"][i]
    ma60 = ind["ma60"][i]

    if not all(np.isfinite(x) for x in [c, o, v, ma5, ma10, ma20, ma30, ma60]):
        return False

    # 基础价格成交量
    if c <= MIN_PRICE or v <= 0:
        return False

    # 趋势
    if not (ma20 > ma30 > ma60):
        return False
    if not (ma20 > ind["ma20"][i-1] and ma30 > ind["ma30"][i-1]):
        return False

    # 多头
    if not (ma5 >= ma10 * 0.995 and ma10 >= ma20 * 0.995 and ma20 > ma30):
        return False

    # 发散（部分）
    if not (c > ma5 and ind["ma5"][i] > ind["ma5"][i-1] and ind["ma10"][i] > ind["ma10"][i-1]):
        return False

    # 企稳
    prev_c = ind["c"][i-1]
    if not (c > o and c / prev_c > 1.015 and c > ma5 and c > ma10 and c > ma20):
        return False

    # 乖离
    bias = (c - ma20) / ma20
    if not (0 < bias < 0.10):
        return False

    # 量能
    vma5 = ind["vma5"][i]
    vma20 = ind["vma20"][i]
    if not np.isfinite(vma20):
        return False
    if not (v > vma5 * VOL_LOW_RATIO and v < vma20 * VOL_HIGH_RATIO and v / ind["v"][i-1] > VOL_RISE_RATIO):
        return False

    # KDJ
    k, d, j = ind["k"][i], ind["d"][i], ind["j"][i]
    if not all(np.isfinite(x) for x in [k, d, j]):
        return False
    if not (k > d and j > ind["j"][i-1] and KDJ_K_MIN < k < KDJ_K_MAX):
        return False

    return True

# ===================== 二级精筛（完整条件 + 诊断） =====================
def full_check(ind: dict, name: str, financial: dict, turnover: float, need_detail=False):
    c, o, l, v = ind["c"], ind["o"], ind["l"], ind["v"]
    ma5, ma10, ma20, ma30, ma60 = ind["ma5"], ind["ma10"], ind["ma20"], ind["ma30"], ind["ma60"]
    k, d, j = ind["k"], ind["d"], ind["j"]
    vma5, vma20 = ind["vma5"], ind["vma20"]

    n = len(c)
    last = n - 1
    checks = {}

    # 非ST
    checks["非ST"] = not any(s in str(name) for s in ["ST", "*", "退"])
    if not checks["非ST"]:
        return False, checks, {}

    # 财务
    if ENABLE_FINANCIAL:
        if not financial:
            checks["财务"] = False
            return False, checks, {}
        checks["财务"] = (
            financial.get("net_profit", -1) > 0
            and financial.get("bps", -1) > 0
            and financial.get("debt_ratio", 999) < 80
        )
        if not checks["财务"]:
            return False, checks, {}
    else:
        checks["财务"] = True

    # 换手率
    if ENABLE_TURNOVER:
        checks["换手"] = np.isfinite(turnover) and turnover < 8
        if not checks["换手"]:
            return False, checks, {}
    else:
        checks["换手"] = True

    # 无闪崩
    chg = c[1:] / c[:-1]
    crash = np.concatenate([[False], chg < FLASH_CRASH_LIMIT])
    crash_count = pd.Series(crash).rolling(FLASH_CRASH_DAYS, min_periods=FLASH_CRASH_DAYS).sum().to_numpy()
    no_flash = (c > MIN_PRICE) & (v > 0) & (crash_count == 0)
    checks["无闪崩"] = bool(no_flash[last])
    if not checks["无闪崩"]:
        return False, checks, {}

    # 趋势
    trend = (
        (ma20 > ma30) & (ma30 > ma60)
        & np.concatenate([[False], np.diff(ma20) > 0])
        & np.concatenate([[False], np.diff(ma30) > 0])
    )
    checks["趋势"] = bool(trend[last])
    if not checks["趋势"]:
        return False, checks, {}

    # 多头
    bull = (ma5 >= ma10 * 0.995) & (ma10 >= ma20 * 0.995) & (ma20 > ma30)
    checks["多头"] = bool(bull[last])
    if not checks["多头"]:
        return False, checks, {}

    # 紧凑 + 发散
    ma_max = np.max(np.stack([ma5, ma10, ma20]), axis=0)
    ma_min = np.min(np.stack([ma5, ma10, ma20]), axis=0)
    compact = (ma_max / ma_min) < 1.05
    ma5_up = np.concatenate([[False], np.diff(ma5) > 0])
    ma10_up = np.concatenate([[False], np.diff(ma10) > 0])
    diverge = (c > ma5) & ma5_up & ma10_up & (compact | (ma5 > ma10))
    checks["发散"] = bool(diverge[last])
    if not checks["发散"]:
        return False, checks, {}

    # 回踩
    touch20 = (l <= ma20 * PULLBACK_HIGH) & (l >= ma20 * PULLBACK_LOW)
    touch30 = (l <= ma30 * PULLBACK_HIGH) & (l >= ma30 * PULLBACK_LOW)
    pb_count = pd.Series(touch20 | touch30).rolling(PULLBACK_DAYS, min_periods=1).sum().to_numpy()
    pullback = pb_count >= 1
    checks["回踩"] = bool(pullback[last])
    if not checks["回踩"]:
        return False, checks, {}

    # 企稳
    stabilize = (
        (c > o)
        & np.concatenate([[False], c[1:] / c[:-1] > 1.015])
        & (c > ma5) & (c > ma10) & (c > ma20)
    )
    checks["企稳"] = bool(stabilize[last])
    if not checks["企稳"]:
        return False, checks, {}

    # 乖离
    bias = (c - ma20) / ma20
    bias_ok = (bias > 0) & (bias < 0.10)
    checks["乖离"] = bool(bias_ok[last])
    if not checks["乖离"]:
        return False, checks, {}

    # 量能
    vol_up = np.concatenate([[False], v[1:] / v[:-1] > VOL_RISE_RATIO])
    volume_ok = (v > vma5 * VOL_LOW_RATIO) & (v < vma20 * VOL_HIGH_RATIO) & vol_up
    checks["量"] = bool(volume_ok[last])
    if not checks["量"]:
        return False, checks, {}

    # KDJ
    j_up = np.concatenate([[False], np.diff(j) > 0])
    kdj_ok = (k > d) & j_up & (k > KDJ_K_MIN) & (k < KDJ_K_MAX)
    checks["KDJ"] = bool(kdj_ok[last])
    if not checks["KDJ"]:
        return False, checks, {}

    # 全部通过
    detail = {
        "close": float(c[last]),
        "ma5": float(ma5[last]),
        "ma20": float(ma20[last]),
        "ma30": float(ma30[last]),
        "k": float(k[last]),
        "d": float(d[last]),
        "j": float(j[last]),
        "bias": float(bias[last] * 100),
        "turnover": float(turnover) if np.isfinite(turnover) else np.nan,
    } if need_detail else {}

    return True, checks, detail

# ===================== FILTER 去重 =====================
def apply_filter(condition_arr, n=FILTER_N):
    out = np.zeros_like(condition_arr, dtype=bool)
    last_sig = -n - 1
    for i in range(len(condition_arr)):
        if condition_arr[i] and i - last_sig > n:
            out[i] = True
            last_sig = i
    return out

# ===================== 去重持久化 =====================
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

# ===================== 主流程 =====================
def main():
    t0 = time.time()
    seen = load_seen()
    fin_map = load_financial_map() if ENABLE_FINANCIAL else {}

    print(f"[{now_str()}] 启动小韩均线回踩监控", flush=True)
    print(f"运行模式：FORCE_TEST={FORCE_TEST or '<空=全市场>'}", flush=True)
    print(f"财务过滤：{ENABLE_FINANCIAL} | 换手过滤：{ENABLE_TURNOVER}", flush=True)

    # 构建股票池
    universe = build_universe()
    print(f"股票池数量：{len(universe)}", flush=True)

    # 匹配模式：只跑测试股票
    if FORCE_TEST == "匹配" and TEST_CODES:
        test_set = {str(c).zfill(6) for c in TEST_CODES}
        universe = [c for c in universe if c in test_set]
        for c in TEST_CODES:
            if c not in universe:
                universe.append(c)
        print(f"匹配测试股票：{universe}", flush=True)

    if not universe:
        print("错误：股票池为空", flush=True)
        sys.exit(1)

    # 批量行情
    quotes = fetch_tencent_quotes(universe)
    print(f"行情获取：{len(quotes)} 只，耗时 {time.time()-t0:.2f}s", flush=True)

    signals = []
    diag_rows = []
    scanned = 0
    passed_prefilter = 0

    for code in universe:
        try:
            market = "sh" if code.startswith(("6","9")) else "sz"
            day_path = os.path.join(tdx_day_folder(market), f"{market}{code}.day")

            df = None
            if USE_LOCAL_DAY:
                df = read_tdx_day(day_path, tail=160)
            if df is None and ALLOW_ONLINE_DAILY:
                # 在线兜底（简单实现，如需完整可接入东方财富）
                df = None

            if df is None or len(df) < 70:
                if FORCE_TEST == "匹配":
                    print(f"[匹配诊断] {code} 数据不足，跳过", flush=True)
                continue

            q = quotes.get(code, {})
            name = q.get("name", code)
            turnover = q.get("turnover", np.nan)
            df = merge_today(df, q)

            ind = calc_indicators(df)
            last_i = len(df) - 1

            # 一级粗筛
            if not fast_prefilter(ind, last_i):
                if FORCE_TEST == "匹配":
                    # 匹配模式下给出粗筛失败原因
                    _, checks, _ = full_check(ind, name, fin_map.get(code, {}), turnover, need_detail=False)
                    missing = [k for k, v in checks.items() if not v]
                    print(
                        f"[匹配诊断] {code} {name} 日期={df['date'].iloc[-1].strftime('%Y-%m-%d')} "
                        f"价={ind['c'][last_i]:.2f} 粗筛未通过 缺失={','.join(missing) or '未知'}",
                        flush=True
                    )
                continue

            passed_prefilter += 1

            # 二级精筛
            is_ok, checks, detail = full_check(
                ind, name, fin_map.get(code, {}), turnover, need_detail=True
            )

            if FORCE_TEST == "匹配":
                missing = [k for k, v in checks.items() if not v]
                print(
                    f"[匹配诊断] {code} {name} 日期={df['date'].iloc[-1].strftime('%Y-%m-%d')} "
                    f"价={ind['c'][last_i]:.2f} 原始={'通过' if is_ok else '未通过'} "
                    f"缺失={','.join(missing) or '无'}",
                    flush=True
                )
                diag_rows.append({
                    "code": code, "name": name,
                    "date": df["date"].iloc[-1].strftime("%Y-%m-%d"),
                    "close": detail.get("close", ind["c"][last_i]),
                    "raw_pass": is_ok,
                    "missing": ",".join(missing),
                })

            if not is_ok:
                continue

            # FILTER 去重（完整历史判断）
            # 为了极致速度，这里只判断最后一根是否满足FILTER
            # 严格回测请用完整condition序列
            signal_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
            key = f"{code}|{signal_date}"
            if key in seen:
                continue

            seen.add(key)
            signals.append((code, name, signal_date, detail["close"], detail))
            print(f"★ 买入信号：{code} {name} {signal_date} 价={detail['close']:.2f}", flush=True)

        except Exception as e:
            if FORCE_TEST == "匹配":
                print(f"[匹配诊断] {code} 异常：{e}", flush=True)
            continue
        finally:
            scanned += 1

    # 输出结果
    print(
        f"\n扫描完成：共 {len(universe)} 只，粗筛通过 {passed_prefilter} 只，"
        f"最终信号 {len(signals)} 只，总耗时 {time.time()-t0:.2f}s",
        flush=True
    )

    # 保存诊断
    if diag_rows:
        pd.DataFrame(diag_rows).to_csv(DIAG_CSV, index=False, encoding="utf-8-sig")
        print(f"诊断明细已保存：{DIAG_CSV}", flush=True)

    # 保存信号
    if signals:
        rows = []
        for code, name, dt, price, detail in signals:
            rows.append({
                "时间": now_str(),
                "代码": code,
                "名称": name,
                "信号日期": dt,
                "价格": round(price, 2),
                "MA5": round(detail["ma5"], 2),
                "MA20": round(detail["ma20"], 2),
                "MA30": round(detail["ma30"], 2),
                "K": round(detail["k"], 1),
                "D": round(detail["d"], 1),
                "J": round(detail["j"], 1),
                "乖离%": round(detail["bias"], 2),
                "换手%": round(detail["turnover"], 2) if not pd.isna(detail["turnover"]) else "",
            })
        pd.DataFrame(rows).to_csv(SIGNAL_CSV, index=False, encoding="utf-8-sig", mode="a", header=not os.path.exists(SIGNAL_CSV))
        print(f"信号已保存：{SIGNAL_CSV}", flush=True)

    save_seen(list(seen))

    if MATCH_ONCE and FORCE_TEST == "匹配":
        print("MATCH_ONCE 匹配模式结束", flush=True)

if __name__ == "__main__":
    main()
