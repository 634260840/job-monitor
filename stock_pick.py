# -*- coding: utf-8 -*-
"""
GitHub Actions A股交易时间每15分钟选股 + 中文名补全 + 结论卡分析 + 钉钉双消息推送 + data/增量CSV
- 仅沪深主板非ST
- 自动/手动模式：一次启动后，在交易时间范围内每隔15分钟自动运行，午休休眠，15:00收盘退出
- 真实代码列表优先本地名称缓存筛选，在线接口带重试，彻底避免ConnectionResetError和号段枚举
- 腾讯批量快照粗筛 + 20线程并发拉腾讯日线(qfq前复权)
- 盘中用实时快照更新当天K线
- 增量写入 data/stock_pick_signals.csv 和 data/stock_pick_latest.csv
- 对最新选出票补中文名 + 并发结论卡分析 + 单独保存与推送分析结果
依赖: pandas numpy requests akshare
"""
import os
# 禁用 tqdm 进度条，保持日志干净
os.environ["TQDM_DISABLE"] = "1"

import sys
import re
import time
import json
import hmac
import base64
import hashlib
import urllib.parse
import traceback
from datetime import datetime, time as dtime, timedelta, date as dt_date
from zoneinfo import ZoneInfo
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import pandas as pd
import requests

try:
    import akshare as ak
except Exception:
    ak = None

# ============================================================
# 配置区
# ============================================================
DEFAULT_DINGTALK_WEBHOOK = "https://oapi.dingtalk.com/robot/send?access_token=f1b5f5d5e2efe419f5287ea436b2e69adef0bb41224a9fdcbb9698b213721a56"
DEFAULT_DINGTALK_SECRET  = ""
DEFAULT_DINGTALK_KEYWORD = "选股"

DINGTALK_WEBHOOK = os.environ.get("DINGTALK_WEBHOOK", "").strip() or DEFAULT_DINGTALK_WEBHOOK
DINGTALK_SECRET  = os.environ.get("DINGTALK_SECRET", "").strip()  or DEFAULT_DINGTALK_SECRET
DINGTALK_KEYWORD = os.environ.get("DINGTALK_KEYWORD", "").strip() or DEFAULT_DINGTALK_KEYWORD
SEND_IF_EMPTY    = os.environ.get("SEND_IF_EMPTY", "1") == "1"
FORCE_RUN        = os.environ.get("FORCE_RUN", "0") == "1"
GITHUB_EVENT     = os.environ.get("GITHUB_EVENT_NAME", "")

KEEP_BARS = 260
MAX_WORKERS = 20
IO_WORKERS  = min(16, (os.cpu_count() or 4) * 2)
TIMEOUT = 10

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
    "Referer": "https://gu.qq.com/"
}

CN_TZ = ZoneInfo("Asia/Shanghai")
NAME_CSV_PATH = "stock_names_cache.csv"
TRADE_DATES_CACHE_PATH = os.path.join("data", "trade_dates_cache.csv")
GLOBAL_NAME_MAP = {}
GLOBAL_MAIN_CODES = None

# A股节假日硬编码兜底（AKShare 失败时用），运行日前后可手工补充
FALLBACK_HOLIDAYS = {
    # 2024
    "2024-01-01",
    "2024-02-09", "2024-02-12", "2024-02-13", "2024-02-14", "2024-02-15", "2024-02-16",
    "2024-04-04", "2024-04-05",
    "2024-05-01", "2024-05-02", "2024-05-03",
    "2024-06-10",
    "2024-09-16", "2024-09-17",
    "2024-10-01", "2024-10-02", "2024-10-03", "2024-10-04", "2024-10-07",
    # 2025
    "2025-01-01",
    "2025-01-28", "2025-01-29", "2025-01-30", "2025-01-31", "2025-02-03", "2025-02-04",
    "2025-04-04",
    "2025-05-01", "2025-05-02", "2025-05-05",
    "2025-06-02",
    "2025-10-01", "2025-10-02", "2025-10-03", "2025-10-06", "2025-10-07", "2025-10-08",
    # 2026
    "2026-01-01", "2026-01-02",
    "2026-02-16", "2026-02-17", "2026-02-18", "2026-02-19", "2026-02-20",
    "2026-04-06",
    "2026-05-01",
    "2026-06-19",
    "2026-09-25",
    "2026-10-01", "2026-10-02", "2026-10-05", "2026-10-06", "2026-10-07",
}

# 动态交易日集合
TRADE_DATE_SET = None
TRADE_DATE_TRIED = False


# ============================================================
# 北京时间工具
# ============================================================
def bj_now() -> datetime:
    return datetime.now(CN_TZ)

def bj_now_str() -> str:
    return bj_now().strftime("%Y-%m-%d %H:%M:%S")


# ============================================================
# 交易日 & 交易时段判断
# ============================================================
def _save_trade_dates(s: set, path: str):
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        pd.DataFrame({"trade_date": sorted(s)}).to_csv(path, index=False, encoding="utf-8-sig")
    except Exception:
        pass

def _load_trade_dates_from_cache(path: str):
    if not os.path.exists(path):
        return None
    df = read_csv_auto(path)
    if df is None or df.empty:
        return None
    col = df.columns[0]
    s = set(pd.to_datetime(df[col], errors="coerce").dropna().dt.strftime("%Y-%m-%d").tolist())
    return s or None

def _fetch_index_kline_dates(symbol: str = "sh000001", count: int = 2500):
    """从腾讯指数K线提取历史交易日，作为交易日历备用源"""
    try:
        url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={symbol},day,,,{count},qfq"
        r = requests.get(url, headers=HEADERS, timeout=TIMEOUT)
        js = r.json()
        data = js.get("data", {}).get(symbol, {})
        klines = data.get("qfqday") or data.get("day") or []
        dates = []
        for k in klines:
            if len(k) >= 1 and k[0]:
                dates.append(str(k[0])[:10])
        return set(dates) if dates else None
    except Exception:
        return None

def load_trade_date_set():
    """
    获取全量交易日历：
    1) 本地缓存 data/trade_dates_cache.csv
    2) AKShare 新版 calendar_trade_date_hist_sina / 旧版 tool_trade_date_hist_sina
    3) 腾讯上证指数日线提取历史交易日
    4) 失败返回 None，回退 FALLBACK_HOLIDAYS
    """
    global TRADE_DATE_SET, TRADE_DATE_TRIED
    if TRADE_DATE_SET is not None:
        return TRADE_DATE_SET
    if TRADE_DATE_TRIED:
        return None
    TRADE_DATE_TRIED = True

    # 1) 本地缓存
    s = _load_trade_dates_from_cache(TRADE_DATES_CACHE_PATH)
    if s:
        TRADE_DATE_SET = s
        print(f"[交易日历] 本地缓存加载交易日 {len(s)} 天", flush=True)
        return s

    # 2) AKShare
    if ak is not None:
        for api_name in ("calendar_trade_date_hist_sina", "tool_trade_date_hist_sina"):
            fn = getattr(ak, api_name, None)
            if fn is None:
                continue
            try:
                df = fn()
                if df is not None and not df.empty:
                    col = df.columns[0]
                    s = set(pd.to_datetime(df[col], errors="coerce").dropna().dt.strftime("%Y-%m-%d").tolist())
                    if s:
                        TRADE_DATE_SET = s
                        _save_trade_dates(s, TRADE_DATES_CACHE_PATH)
                        print(f"[交易日历] {api_name} 加载交易日 {len(s)} 天", flush=True)
                        return s
            except Exception:
                # 静默尝试下一个接口
                continue

    # 3) 腾讯指数日线兜底
    s = _fetch_index_kline_dates("sh000001", 2500)
    if s:
        TRADE_DATE_SET = s
        _save_trade_dates(s, TRADE_DATES_CACHE_PATH)
        print(f"[交易日历] 腾讯指数日线加载交易日 {len(s)} 天", flush=True)
        return s

    print("[交易日历] 使用内置节假日表兜底判断", flush=True)
    return None


def is_trading_day(d: dt_date) -> bool:
    """
    判断 d 是否为 A 股交易日。
    周末直接 False；法定节假日直接 False；
    若动态交易日历可用：在集合内为True；超过集合最大日期（如盘中今天）按非节假日兜底。
    """
    if d.weekday() >= 5:
        return False
    if d.isoformat() in FALLBACK_HOLIDAYS:
        return False
    s = load_trade_date_set()
    if s is not None:
        iso = d.isoformat()
        if iso in s:
            return True
        max_d = max(s) if s else ""
        # 若今天超出历史K线最大日期（例如盘中当天尚未入库），按工作日+非节假日兜底
        if iso > max_d:
            return True
        return False
    return True


def is_a_share_trading_time(now_cn: datetime) -> bool:
    """A股连续竞价时段：09:30–11:30、13:00–15:00"""
    if not is_trading_day(now_cn.date()):
        return False
    t = now_cn.time()
    morning = dtime(9, 30) <= t <= dtime(11, 30)
    afternoon = dtime(13, 0) <= t <= dtime(15, 0)
    return morning or afternoon


# ============================================================
# 基础工具 / 名称判断
# ============================================================
def has_chinese(s: str) -> bool:
    return bool(re.search(r'[\u4e00-\u9fa5]', str(s or '')))

def is_bad_name(name: str, code: str) -> bool:
    c = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
    n = str(name or "").strip()
    if not n or n == c or n.isdigit():
        return True
    low = n.lower()
    if low.startswith(("sh", "sz", "bj")) and low[2:].isdigit():
        return True
    if low in ("nan", "none", "null"):
        return True
    if re.fullmatch(r'\d{6}', n):
        return True
    return False

def read_csv_auto(fp):
    for enc in ('utf-8-sig', 'utf-8', 'gbk', 'gb18030'):
        try:
            return pd.read_csv(fp, encoding=enc)
        except UnicodeDecodeError:
            continue
        except pd.errors.EmptyDataError:
            return None
    return None

def find_col(df, candidates):
    cols = {str(c).strip().lower(): c for c in df.columns}
    for c in candidates:
        if c.lower() in cols:
            return cols[c.lower()]
    return None

def safe_float(x, default=0.0):
    try:
        v = float(x)
        return default if (np.isnan(v) or np.isinf(v)) else v
    except Exception:
        return default

def num(v):
    try:
        return pd.to_numeric(v, errors="coerce")
    except Exception:
        return np.nan

def safe_call(fn, default=None):
    try:
        r = fn()
        if r is None or (isinstance(r, pd.DataFrame) and r.empty):
            return default
        return r
    except Exception:
        return default


# ============================================================
# 名称多源查询（批量 + 单票兜底）
# ============================================================
def _http_fetch_name(code: str) -> str:
    code = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
    try:
        url = "https://push2.eastmoney.com/api/qt/stock/get"
        params = {"secid": f"{'1' if code.startswith(('6','5','9')) else '0'}.{code}", "fields": "f57,f58"}
        r = requests.get(url, params=params, timeout=5, headers={"User-Agent": "Mozilla/5.0"})
        data = (r.json() or {}).get("data") or {}
        nm = data.get("f58")
        if nm and has_chinese(nm):
            return str(nm).strip()
    except Exception:
        pass
    try:
        prefix = "sh" if code.startswith(('6','5','9')) else "sz"
        r = requests.get(f"https://hq.sinajs.cn/list={prefix}{code}", timeout=5,
                         headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn"})
        m = re.search(r'"([^,"]+)', r.text)
        if m and has_chinese(m.group(1)):
            return m.group(1).strip()
    except Exception:
        pass
    try:
        prefix = "sh" if code.startswith(('6','5','9')) else "sz"
        r = requests.get(f"https://qt.gtimg.cn/q={prefix}{code}", timeout=5, headers={"User-Agent": "Mozilla/5.0"})
        parts = r.text.split('~')
        if len(parts) > 2 and has_chinese(parts[1]):
            return parts[1].strip()
    except Exception:
        pass
    return ""

def _ak_fetch_name(code: str) -> str:
    code = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
    if ak is None:
        return ""
    try:
        df = ak.stock_individual_info_em(symbol=code)
        if df is not None and not df.empty:
            d = dict(zip(df["item"].astype(str), df["value"].astype(str)))
            nm = d.get("股票简称") or d.get("简称")
            if nm and has_chinese(nm):
                return str(nm).strip()
    except Exception:
        pass
    return ""

def fetch_name_multi(code: str) -> str:
    c = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
    if c in GLOBAL_NAME_MAP and has_chinese(GLOBAL_NAME_MAP[c]):
        return GLOBAL_NAME_MAP[c]
    for fn in (_http_fetch_name, _ak_fetch_name):
        nm = fn(c)
        if nm and has_chinese(nm):
            GLOBAL_NAME_MAP[c] = nm
            return nm
    return ""

def build_global_name_map(base_dir):
    """加载/更新全市场中文名称缓存"""
    global GLOBAL_NAME_MAP
    if GLOBAL_NAME_MAP:
        return GLOBAL_NAME_MAP

    nmap = {}

    def add(code, name):
        c = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
        if len(c) != 6:
            return
        n = str(name or "").strip()
        if is_bad_name(n, c) or not has_chinese(n):
            return
        nmap[c] = n

    for fn in ['stock_meta.csv', 'stock_name.csv', '名称.csv', '股票列表.csv']:
        p = os.path.join(base_dir, fn)
        if os.path.exists(p):
            df = read_csv_auto(p)
            if df is not None and not df.empty:
                df.columns = [str(c).strip().lower() for c in df.columns]
                c_code = find_col(df, ['code','代码','ts_code','symbol'])
                c_name = find_col(df, ['name','名称','股票名称'])
                if c_code and c_name:
                    for _, r in df.iterrows():
                        add(r[c_code], r[c_name])

    cache_p = os.path.join(base_dir, NAME_CSV_PATH)
    if os.path.exists(cache_p):
        df = read_csv_auto(cache_p)
        if df is not None and not df.empty:
            df.columns = [str(c).strip().lower() for c in df.columns]
            c_code = find_col(df, ['code','代码'])
            c_name = find_col(df, ['name','名称'])
            if c_code and c_name:
                for _, r in df.iterrows():
                    add(r[c_code], r[c_name])

    # 仅当本地缓存不足时才联网补全
    if ak is not None and len(nmap) < 4000:
        for _ in range(2):
            try:
                df = ak.stock_info_a_code_name()
                if df is not None and not df.empty:
                    c_code = find_col(df, ['code','代码'])
                    c_name = find_col(df, ['name','名称'])
                    if c_code and c_name:
                        for _, r in df.iterrows():
                            add(r[c_code], r[c_name])
                break
            except Exception:
                time.sleep(1)

    if nmap:
        try:
            old_count = 0
            if os.path.exists(cache_p):
                old_df = read_csv_auto(cache_p)
                old_count = len(old_df) if old_df is not None else 0
            if len(nmap) >= old_count:
                cache_df = pd.DataFrame({'code': list(nmap.keys()), 'name': list(nmap.values())})
                cache_df.to_csv(cache_p, index=False, encoding='utf-8-sig')
        except Exception:
            pass

    GLOBAL_NAME_MAP = nmap
    print(f"[名称映射] 加载中文名称数量: {len(GLOBAL_NAME_MAP)}", flush=True)
    return nmap

def get_cn_name(code: str, fallback: str = "") -> str:
    c = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
    nm = GLOBAL_NAME_MAP.get(c)
    if nm and has_chinese(nm):
        return nm
    nm = fetch_name_multi(c)
    if nm:
        return nm
    return fallback if (not is_bad_name(fallback, c) and has_chinese(fallback)) else c

def ensure_names_for_codes(codes, workers: int = IO_WORKERS) -> dict:
    uniq = list({''.join(ch for ch in str(c) if ch.isdigit())[-6:].zfill(6) for c in codes})
    need = [c for c in uniq if not (c in GLOBAL_NAME_MAP and has_chinese(GLOBAL_NAME_MAP[c]))]
    if need:
        print(f"[名称补全] 需联网补全 {len(need)} 只...", flush=True)
        with ThreadPoolExecutor(max_workers=workers) as ex:
            futs = {ex.submit(fetch_name_multi, c): c for c in need}
            for fut in as_completed(futs):
                c = futs[fut]
                try:
                    nm = fut.result()
                    if nm and has_chinese(nm):
                        GLOBAL_NAME_MAP[c] = nm
                except Exception:
                    pass
    return {c: GLOBAL_NAME_MAP.get(c, c) for c in uniq}


# ============================================================
# 指标函数
# ============================================================
def SMA_fast(s, n, m=1): return s.ewm(alpha=m/n, adjust=False).mean()
def MA(s, n): return s.rolling(n, min_periods=n).mean()
def LLV(s, n): return s.rolling(n, min_periods=1).min()
def HHV(s, n): return s.rolling(n, min_periods=1).max()
def REF(s, n): return s.shift(n)
def COUNT(cond, n): return cond.fillna(False).astype(int).rolling(n, min_periods=1).sum()

def FILTER(sig, n):
    arr = sig.fillna(False).astype(bool).values
    out = np.zeros(len(arr), dtype=bool)
    block_until = -1
    for i in range(len(arr)):
        if i <= block_until:
            continue
        if arr[i]:
            out[i] = True
            block_until = i + n - 1
    return pd.Series(out, index=sig.index)

def safe_div(a, b):
    b2 = b.replace(0, np.nan) if isinstance(b, pd.Series) else b
    return a / b2

def is_main_board(code: str) -> bool:
    if not code or len(code) != 6 or not code.isdigit():
        return False
    return code.startswith(('600','601','603','605','000','001','002','003'))


# ============================================================
# 公式计算
# ============================================================
def calc_signals(df, name, code, capital=0, net_profit=1, revenue=1, debt_ratio=50):
    C = df['close']; O = df['open']; H = df['high']; L = df['low']; V = df['volume']
    MA5, MA10 = MA(C,5), MA(C,10)
    MA20, MA30, MA60 = MA(C,20), MA(C,30), MA(C,60)

    name_u = str(name).upper()
    is_st = ('ST' in name_u) or ('*ST' in name_u) or ('退' in name_u)

    llv9, hhv9 = LLV(L,9), HHV(H,9)
    rsv = (C - llv9) / (hhv9 - llv9).replace(0, np.nan) * 100
    K = SMA_fast(rsv, 3, 1)
    D = SMA_fast(K, 3, 1)
    J = 3*K - 2*D

    非ST = not is_st
    财务 = (net_profit > 0) and (revenue > 0) and (debt_ratio < 80)
    无闪崩 = (C > 2) & (V > 0) & (COUNT(C / REF(C,1) < 0.92, 15) == 0)
    趋势 = (MA20 > MA30) & (MA30 > MA60) & (MA20 > REF(MA20,1)) & (MA30 > REF(MA30,1))
    多头 = (MA5 >= MA10*0.995) & (MA10 >= MA20*0.995) & (MA20 > MA30)

    mx = pd.concat([MA5,MA10,MA20], axis=1).max(axis=1)
    mn = pd.concat([MA5,MA10,MA20], axis=1).min(axis=1)
    紧凑 = safe_div(mx, mn) < 1.05

    发散 = (C > MA5) & (MA5 > REF(MA5,1)) & (MA10 > REF(MA10,1)) & (紧凑 | (MA5 > MA10))
    回踩 = (COUNT((L <= MA20*1.03) & (L >= MA20*0.96), 8) >= 1) | \
           (COUNT((L <= MA30*1.03) & (L >= MA30*0.96), 8) >= 1)
    企稳 = (C > O) & (C/REF(C,1) > 1.015) & (C > MA5) & (C > MA10) & (C > MA20)
    乖离 = ((C-MA20)/MA20 < 0.10) & ((C-MA20)/MA20 > 0)

    MAV5, MAV20 = MA(V,5), MA(V,20)
    量 = (V > MAV5*0.8) & (V < MAV20*2.5) & (V/REF(V,1) > 1.05)

    if capital and capital > 0:
        换手_ser = (V * 100.0) / capital * 100
        换手 = 换手_ser < 8
    else:
        换手_ser = pd.Series(np.nan, index=C.index)
        换手 = pd.Series(True, index=C.index)

    KDJ = (K > D) & (J > REF(J,1)) & (K > 45) & (K < 88)

    cond = (非ST & 财务 & 无闪崩 & 趋势 & 多头 & 发散 & 回踩 &
            企稳 & 乖离 & 量 & 换手 & KDJ).fillna(False)
    选股 = FILTER(cond, 10)

    return pd.DataFrame({
        'date': df['date'],
        'close': C,
        '换手率': 换手_ser,
        '选股': 选股.values
    })


# ============================================================
# 代码列表（优先本地缓存，彻底避免AKShare连接重置报错）
# ============================================================
def get_real_main_board_codes():
    # 1) 从已加载的5585只中文名称缓存中筛选主板非ST
    local_codes = []
    for code, name in GLOBAL_NAME_MAP.items():
        c = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
        nm = str(name or '').strip()
        if not is_main_board(c):
            continue
        if is_bad_name(nm, c):
            continue
        up = nm.upper()
        if 'ST' in up or '退' in nm:
            continue
        local_codes.append(c)
    local_codes = list(dict.fromkeys(local_codes))
    if len(local_codes) >= 2000:
        print(f"[代码源] 本地名称缓存筛选沪深主板非ST代码数: {len(local_codes)}", flush=True)
        return local_codes

    # 2) 本地不足时才尝试在线接口（带重试，静默失败）
    if ak is not None:
        for attempt in range(3):
            try:
                df = ak.stock_info_a_code_name()
                if df is not None and not df.empty:
                    df = df.copy()
                    code_col = find_col(df, ['code', '代码'])
                    name_col = find_col(df, ['name', '名称'])
                    if code_col and name_col:
                        out = []
                        for _, r in df.iterrows():
                            code = ''.join(ch for ch in str(r[code_col]) if ch.isdigit())[-6:].zfill(6)
                            name = str(r[name_col] or '').strip()
                            if not is_main_board(code):
                                continue
                            if is_bad_name(name, code):
                                continue
                            up = name.upper()
                            if 'ST' in up or '退' in name:
                                continue
                            out.append(code)
                            GLOBAL_NAME_MAP[code] = name
                        out = list(dict.fromkeys(out))
                        if out:
                            print(f"[代码源] AKShare 真实沪深主板非ST代码数: {len(out)}", flush=True)
                            return out
            except Exception:
                time.sleep(1.5)

    if local_codes:
        print(f"[代码源] 使用本地部分缓存沪深主板非ST代码数: {len(local_codes)}", flush=True)
        return local_codes

    return None


def build_all_main_board_codes():
    global GLOBAL_MAIN_CODES
    if GLOBAL_MAIN_CODES:
        return GLOBAL_MAIN_CODES

    real = get_real_main_board_codes()
    if real:
        GLOBAL_MAIN_CODES = real
        return real

    print("[代码源] 回退到号段枚举", flush=True)
    codes = []
    for prefix in ('600', '601', '603', '605'):
        for i in range(1000):
            codes.append(f"{prefix}{i:03d}")
    for prefix in ('000', '001', '002', '003'):
        for i in range(1000):
            codes.append(f"{prefix}{i:03d}")
    GLOBAL_MAIN_CODES = codes
    return codes

def to_tencent_symbol(code: str) -> str:
    return ('sh' if code.startswith('6') else 'sz') + code


# ============================================================
# 腾讯批量快照
# ============================================================
def fetch_snapshot_batch(codes_batch):
    syms = ','.join(to_tencent_symbol(c) for c in codes_batch)
    url = f"http://qt.gtimg.cn/q={syms}"
    out = {}
    try:
        r = requests.get(url, headers=HEADERS, timeout=TIMEOUT)
        r.encoding = 'gbk'
        text = r.text
        for line in text.strip().split('\n'):
            if '="' not in line: continue
            key, val = line.split('="', 1)
            val = val.rstrip('";')
            parts = val.split('~')
            if len(parts) < 50: continue
            code = key.split('_')[-1][2:]
            name = parts[1].strip()
            price = float(parts[3]) if parts[3] else 0.0
            pre_close = float(parts[4]) if parts[4] else 0.0
            open_p = float(parts[5]) if parts[5] else 0.0
            vol_hand = float(parts[6]) if parts[6] else 0.0
            pct = float(parts[32]) if len(parts) > 32 and parts[32] else 0.0
            high_p = float(parts[33]) if len(parts) > 33 and parts[33] else 0.0
            low_p = float(parts[34]) if len(parts) > 34 and parts[34] else 0.0
            turn = float(parts[38]) if len(parts) > 38 and parts[38] else 0.0
            float_mv = float(parts[44]) if len(parts) > 44 and parts[44] else 0.0
            out[code] = {
                'code': code, 'name': name, 'price': price,
                'pre_close': pre_close, 'open': open_p,
                'high': high_p, 'low': low_p,
                'pct': pct, 'vol_hand': vol_hand,
                'float_mv': float_mv, 'turn': turn
            }
    except Exception:
        pass
    return out

def get_all_snapshots(codes):
    batches = [codes[i:i+60] for i in range(0, len(codes), 60)]
    snap = {}
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = [ex.submit(fetch_snapshot_batch, b) for b in batches]
        for fut in as_completed(futs):
            try:
                snap.update(fut.result())
            except Exception:
                pass
    return snap


# ============================================================
# 腾讯日线
# ============================================================
def fetch_daily_tx(code: str):
    sym = to_tencent_symbol(code)
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={sym},day,,,{KEEP_BARS},qfq"
    for _ in range(2):
        try:
            r = requests.get(url, headers=HEADERS, timeout=TIMEOUT)
            js = r.json()
            data = js.get('data', {}).get(sym, {})
            klines = data.get('qfqday') or data.get('day')
            if not klines:
                return None
            rows = []
            for k in klines:
                if len(k) < 6: continue
                rows.append((
                    pd.to_datetime(k[0], errors='coerce'),
                    float(k[1]), float(k[3]), float(k[4]), float(k[2]),
                    float(k[5])
                ))
            df = pd.DataFrame(rows, columns=['date','open','high','low','close','volume'])
            df = df.dropna(subset=['date','close']).sort_values('date').reset_index(drop=True)
            if len(df) < 60: return None
            if len(df) > KEEP_BARS:
                df = df.iloc[-KEEP_BARS:].reset_index(drop=True)
            return df
        except Exception:
            time.sleep(0.2)
    return None


# ============================================================
# 粗筛
# ============================================================
def rough_filter(snap_item):
    name = snap_item['name']
    price = snap_item['price']
    pct = snap_item['pct']
    turn = snap_item['turn']
    float_mv = snap_item['float_mv']

    if price <= 2: return False
    if 'ST' in name.upper() or '退' in name: return False
    if pct <= 1.5: return False
    if turn <= 0 or turn >= 8: return False
    if float_mv <= 10 or float_mv > 5000: return False
    return True


# ============================================================
# 单票处理
# ============================================================
def process_one(snap_item):
    code = snap_item['code']
    name = snap_item['name']
    try:
        df = fetch_daily_tx(code)
        if df is None: return None

        if snap_item['price'] > 0:
            today = pd.Timestamp(bj_now().date())
            realtime_row = {
                'date': today,
                'open': snap_item['open'] if snap_item['open'] > 0 else snap_item['price'],
                'high': snap_item['high'] if snap_item['high'] > 0 else snap_item['price'],
                'low':  snap_item['low']  if snap_item['low']  > 0 else snap_item['price'],
                'close': snap_item['price'],
                'volume': snap_item['vol_hand'],
            }
            if len(df) > 0 and df['date'].iloc[-1].date() == today.date():
                idx = df.index[-1]
                df.at[idx, 'open'] = realtime_row['open']
                df.at[idx, 'high'] = realtime_row['high']
                df.at[idx, 'low'] = realtime_row['low']
                df.at[idx, 'close'] = realtime_row['close']
                df.at[idx, 'volume'] = realtime_row['volume']
            else:
                df = pd.concat([df, pd.DataFrame([realtime_row])], ignore_index=True)

        df['date'] = pd.to_datetime(df['date'], errors='coerce')
        df = df.dropna(subset=['date','close']).sort_values('date').reset_index(drop=True)
        if len(df) > KEEP_BARS:
            df = df.iloc[-KEEP_BARS:].reset_index(drop=True)

        capital = 0
        if snap_item['float_mv'] > 0 and snap_item['price'] > 0:
            capital = snap_item['float_mv'] * 1e8 / snap_item['price']

        res = calc_signals(df, name, code, capital=capital)
        picks = res[res['选股'] == True][['date','close','换手率']].copy()
        if len(picks) == 0: return None
        picks['code'] = code
        picks['name'] = name
        today = pd.Timestamp(bj_now().date())
        mask_today = picks['date'].dt.normalize() == today
        picks.loc[mask_today, '换手率'] = snap_item['turn']
        return picks
    except Exception:
        return None


# ============================================================
# 单票结论卡分析
# ============================================================
def analyze_one_stock(code: str, name: str, cutoff: str):
    code = ''.join(ch for ch in str(code) if ch.isdigit())[-6:].zfill(6)
    if is_bad_name(name, code) or not has_chinese(name):
        name = get_cn_name(code, code)
    res = {
        'code': code, 'name': name, 'cutoff': cutoff,
        '分析时间': bj_now_str(),
        '结论': '⚠️', 'ROE': None, '现金流/净利润': None,
        '营收增速': None, '利润增速': None, '资产负债率': None,
        'PE': None, 'PB': None, 'PE历史分位': None,
        '负面条数': 0, '负面标题': '', '异常信号': '',
        '主要风险': '', '置信度': '中低'
    }
    if ak is None:
        res['主要风险'] = 'akshare未安装'
        return res

    fin = safe_call(lambda: ak.stock_financial_analysis_indicator(symbol=code, start_year="2020"))
    if isinstance(fin, pd.DataFrame) and not fin.empty:
        fin = fin.copy()
        fin["日期"] = pd.to_datetime(fin["日期"], errors="coerce")
        fin = fin.sort_values("日期")
        latest = fin.iloc[-1]
        def pick(cols):
            for c in fin.columns:
                if any(k in str(c) for k in cols):
                    return num(latest.get(c))
            return np.nan
        res['ROE'] = pick(["净资产收益率"])
        res['资产负债率'] = pick(["资产负债率"])
        res['营收增速'] = pick(["主营业务收入增长率", "营业收入增长率"])
        res['利润增速'] = pick(["净利润增长率"])

    cf = safe_call(lambda: ak.stock_financial_report_sina(stock=code, symbol="现金流量表"))
    inc = safe_call(lambda: ak.stock_financial_report_sina(stock=code, symbol="利润表"))
    if isinstance(cf, pd.DataFrame) and isinstance(inc, pd.DataFrame) and not cf.empty and not inc.empty:
        try:
            cf_col = next((c for c in cf.columns if "经营活动产生的现金流量净额" in str(c)), None)
            inc_col = next((c for c in inc.columns if "净利润" in str(c)), None)
            if cf_col and inc_col:
                ocf = num(cf[cf_col].iloc[0]); np_ = num(inc[inc_col].iloc[0])
                if np_ and np_ != 0 and not np.isnan(np_):
                    res['现金流/净利润'] = ocf / np_
        except Exception:
            pass

    val = safe_call(lambda: ak.stock_a_indicator_lg(symbol=code))
    if isinstance(val, pd.DataFrame) and not val.empty:
        val = val.copy()
        val["trade_date"] = pd.to_datetime(val["trade_date"], errors="coerce")
        val = val[val["trade_date"] <= pd.to_datetime(cutoff)].sort_values("trade_date")
        if not val.empty:
            latest = val.iloc[-1]
            pe = num(latest.get("pe_ttm")); pb = num(latest.get("pb"))
            res['PE'] = pe; res['PB'] = pb
            pe_series = num(val["pe_ttm"]).dropna()
            if len(pe_series) > 20 and not np.isnan(pe):
                res['PE历史分位'] = (pe_series < pe).mean() * 100

    news = safe_call(lambda: ak.stock_news_em(symbol=code))
    if isinstance(news, pd.DataFrame) and not news.empty:
        news = news.copy()
        news["发布时间"] = pd.to_datetime(news["发布时间"], errors="coerce")
        end = pd.to_datetime(cutoff); start = end - timedelta(days=90)
        news = news[(news["发布时间"] >= start) & (news["发布时间"] <= end)]
        neg_kw = ["处罚","问询","诉讼","减持","亏损","下滑","违规","立案",
                  "退市","商誉减值","担保","吞吐量下滑","费率下调","环保限产","反垄断"]
        if not news.empty:
            mask = news["新闻标题"].astype(str).str.contains("|".join(neg_kw), na=False)
            neg = news[mask]
            res['负面条数'] = len(neg)
            res['负面标题'] = '；'.join(neg["新闻标题"].head(3).tolist())

    hard = []
    cfr = res['现金流/净利润']
    if cfr is not None and not np.isnan(cfr) and cfr < 0.5:
        hard.append("经营现金流/净利润<0.5")
    debt = res['资产负债率']
    if debt is not None and not np.isnan(debt) and debt > 70:
        hard.append("资产负债率>70%")
    pct = res['PE历史分位']
    if pct is not None and not np.isnan(pct) and pct > 85:
        hard.append("估值处于历史高位")
    if res['负面条数'] >= 5:
        hard.append(f"近90天负面{res['负面条数']}条")

    res['异常信号'] = '；'.join(hard) if hard else '无'
    res['结论'] = '✅' if not hard else ('⚠️' if len(hard) == 1 else '❌')

    risks = []
    if res['营收增速'] is not None and not np.isnan(res['营收增速']) and res['营收增速'] < 0:
        risks.append(f"营收下滑({res['营收增速']:.2f}%)")
    if res['ROE'] is not None and not np.isnan(res['ROE']) and res['ROE'] < 5:
        risks.append(f"ROE偏低({res['ROE']:.2f}%)")
    if debt is not None and not np.isnan(debt) and debt > 50:
        risks.append(f"负债率偏高({debt:.2f}%)")
    if not risks:
        risks.append("已获取指标未触发明显风险")
    res['主要风险'] = '；'.join(risks[:3])
    return res

def _analyze_wrapper(args):
    code, name, cutoff = args
    try:
        return analyze_one_stock(code, name, cutoff)
    except Exception:
        return {'code': code, 'name': name, 'cutoff': cutoff,
                '分析时间': bj_now_str(), '结论': '⚠️',
                '主要风险': '分析异常', '置信度': '低'}

def analyze_picks(latest_df, cutoff, workers: int = IO_WORKERS):
    if latest_df is None or latest_df.empty:
        return pd.DataFrame()
    tasks = []
    for _, r in latest_df.iterrows():
        code = ''.join(ch for ch in str(r['code']) if ch.isdigit())[-6:].zfill(6)
        name = str(r.get('name', '')).strip()
        if is_bad_name(name, code) or not has_chinese(name):
            name = get_cn_name(code, code)
        tasks.append((code, name, cutoff))
    rows = []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        for res in ex.map(_analyze_wrapper, tasks):
            rows.append(res)
    return pd.DataFrame(rows)


# ============================================================
# data/ 增量保存
# ============================================================
def upsert_csv_incremental(path: str, new_df: pd.DataFrame, key_cols: list):
    if new_df is None or new_df.empty:
        return 0, 0
    new_df = new_df.copy()
    for k in key_cols:
        if k in new_df.columns:
            new_df[k] = new_df[k].astype(str).str.replace('\t', '').str.strip()
    for k in key_cols:
        if k in ('date', 'cutoff'):
            new_df[k] = new_df[k].astype(str).str.slice(0, 10)
    for c in ('code', 'name', '负面标题', '异常信号', '主要风险'):
        if c in new_df.columns:
            new_df[c] = new_df[c].astype(str).replace({'nan': '', 'None': ''})

    old = None
    if os.path.exists(path):
        old = read_csv_auto(path)
        if old is not None and not old.empty:
            old = old.copy()
            for k in key_cols:
                if k in old.columns:
                    old[k] = old[k].astype(str).str.replace('\t', '').str.strip()
            for k in key_cols:
                if k in ('date', 'cutoff'):
                    old[k] = old[k].astype(str).str.slice(0, 10)
            for c in ('code', 'name', '负面标题', '异常信号', '主要风险'):
                if c in old.columns:
                    old[c] = old[c].astype(str).replace({'nan': '', 'None': ''})

    if old is None or old.empty:
        merged = new_df.copy()
        added, skipped = len(merged), 0
    else:
        all_cols = list(old.columns)
        for c in new_df.columns:
            if c not in all_cols:
                all_cols.append(c)
        old = old.reindex(columns=all_cols)
        new_df = new_df.reindex(columns=all_cols)

        old_keys = set(tuple(old[k].astype(str)) for k in key_cols)
        keep_mask = []
        for _, r in new_df.iterrows():
            k = tuple(str(r[k]) for k in key_cols)
            keep_mask.append(k not in old_keys)
        to_add = new_df[pd.Series(keep_mask, index=new_df.index)] if len(new_df) else new_df
        added, skipped = len(to_add), len(new_df) - len(to_add)
        merged = pd.concat([old, to_add], ignore_index=True)

    sort_cols = [c for c in key_cols if c in merged.columns]
    if sort_cols:
        merged = merged.sort_values(sort_cols).reset_index(drop=True)
    merged.to_csv(path, index=False, encoding='utf-8-sig')
    return added, skipped

def save_incremental(result_df, data_dir='data'):
    os.makedirs(data_dir, exist_ok=True)
    signals_path = os.path.join(data_dir, 'stock_pick_signals.csv')
    latest_path  = os.path.join(data_dir, 'stock_pick_latest.csv')

    cols = ['date','code','name','close','换手率','选股记录时间']
    new = result_df.copy()
    new['date'] = pd.to_datetime(new['date'], errors='coerce').dt.strftime('%Y-%m-%d')
    new['code'] = new['code'].astype(str).str.zfill(6)
    if 'name' not in new.columns:
        new['name'] = new['code'].astype(str)
    new['name'] = new['name'].astype(str)
    if '选股记录时间' not in new.columns:
        new['选股记录时间'] = bj_now_str()
    for c in cols:
        if c not in new.columns:
            new[c] = ''
    new = new[cols]

    old = None
    if os.path.exists(signals_path):
        old = read_csv_auto(signals_path)
        if old is not None and not old.empty:
            old['date'] = pd.to_datetime(old['date'], errors='coerce').dt.strftime('%Y-%m-%d')
            old['code'] = old['code'].astype(str).str.replace('\t', '').str.strip().str.zfill(6)
            old['name'] = old['name'].astype(str)
            for c in cols:
                if c not in old.columns:
                    old[c] = ''
            old = old[cols]

    if old is None or old.empty:
        merged = new.copy()
    else:
        new_dates = set(new['date'].dropna().unique().tolist())
        old_keep = old[~old['date'].isin(new_dates)]
        merged = pd.concat([old_keep, new], ignore_index=True)

    merged['date_code'] = merged['date'].astype(str) + '_' + merged['code'].astype(str)
    merged = merged.drop_duplicates(subset=['date_code'], keep='last')
    merged = merged.drop(columns=['date_code'])
    merged = merged[cols].sort_values(['date','code']).reset_index(drop=True)
    merged.to_csv(signals_path, index=False, encoding='utf-8-sig')

    latest_date = new['date'].max() if len(new) else (merged['date'].max() if len(merged) else '')
    latest_df = merged[merged['date'] == latest_date].sort_values('code').copy() if latest_date else pd.DataFrame(columns=cols)
    latest_df.to_csv(latest_path, index=False, encoding='utf-8-sig')

    print(f"增量写入: {signals_path} 总{len(merged)}行, {latest_path} 最新{len(latest_df)}行, 日期={latest_date}", flush=True)
    return merged, latest_df, latest_date

def save_analysis_incremental(analysis_df, data_dir='data'):
    os.makedirs(data_dir, exist_ok=True)
    ana_all_path = os.path.join(data_dir, 'stock_pick_analysis_all.csv')
    ana_latest_path = os.path.join(data_dir, 'stock_pick_analysis_latest.csv')

    ana_cols = ['cutoff','code','name','结论','ROE','现金流/净利润','营收增速','利润增速',
                '资产负债率','PE','PB','PE历史分位','负面条数','负面标题','异常信号',
                '主要风险','置信度','分析时间']
    df = analysis_df.copy()
    if 'name' in df.columns:
        df['name'] = df['name'].astype(str)
    df = df.reindex(columns=[c for c in ana_cols if c in df.columns] +
                    [c for c in df.columns if c not in ana_cols])

    latest_out = df.copy()
    latest_out['code'] = latest_out['code'].astype(str).apply(lambda x: f"\t{x}")
    latest_out.to_csv(ana_latest_path, index=False, encoding='utf-8-sig')

    added, skipped = upsert_csv_incremental(ana_all_path, df, ['cutoff','code'])
    print(f"分析递增写入: {ana_all_path} 新增{added}条, 跳过{skipped}条, 最新{len(df)}条", flush=True)
    return ana_all_path, ana_latest_path


# ============================================================
# 钉钉
# ============================================================
def send_dingtalk(title, markdown_text):
    if not DINGTALK_WEBHOOK:
        print("[钉钉] 未配置 Webhook，跳过")
        return
    url = DINGTALK_WEBHOOK
    if DINGTALK_SECRET:
        ts = str(round(time.time() * 1000))
        string_to_sign = f"{ts}\n{DINGTALK_SECRET}"
        hmac_code = hmac.new(DINGTALK_SECRET.encode('utf-8'),
                             string_to_sign.encode('utf-8'),
                             digestmod=hashlib.sha256).digest()
        sign = urllib.parse.quote_plus(base64.b64encode(hmac_code))
        url = f"{url}&timestamp={ts}&sign={sign}"
    payload = {"msgtype": "markdown",
               "markdown": {"title": f"{DINGTALK_KEYWORD} {title}", "text": markdown_text}}
    try:
        r = requests.post(url, data=json.dumps(payload),
                          headers={'Content-Type': 'application/json'}, timeout=15)
        resp = r.json()
        if resp.get('errcode') == 0: print("[钉钉] 发送成功", flush=True)
        else: print(f"[钉钉] 发送失败: {resp}", flush=True)
    except Exception as e:
        print(f"[钉钉] 异常: {e}", flush=True)

def build_analysis_markdown(analysis_df, latest_date):
    now_s = bj_now_str()
    lines = [
        f"### {DINGTALK_KEYWORD}·分析结论 · {latest_date}",
        f"> 共 **{len(analysis_df)}** 只（缺失项已剔除）｜北京时间 {now_s}",
        "",
    ]
    for _, r in analysis_df.iterrows():
        lines.append(f"**{r['code']} {r['name']}**  结论：{r['结论']}")
        ev = []
        for label, key, suf in [('ROE','ROE','%'), ('现金流/净利润','现金流/净利润',''),
                                 ('营收增速','营收增速','%'), ('利润增速','利润增速','%'),
                                 ('负债率','资产负债率','%'), ('PE','PE','倍'),
                                 ('PB','PB','倍'), ('PE分位','PE历史分位','%')]:
            v = r.get(key)
            if v is not None and not (isinstance(v, float) and np.isnan(v)):
                ev.append(f"{label} {float(v):.2f}{suf}")
        if ev:
            lines.append("- " + "｜".join(ev))
        neg = r.get('负面条数', 0)
        lines.append(f"- 近90天负面：{neg}条" + (f"（{r.get('负面标题','')}）" if neg else ""))
        lines.append(f"- 异常信号：{r.get('异常信号','无')}")
        lines.append(f"- 主要风险：{r.get('主要风险','')}")
        lines.append(f"- 置信度：{r.get('置信度','中低')}")
        lines.append("")
    return "\n".join(lines)


# ============================================================
# 单次执行主逻辑（完整选股+分析+推送）
# ============================================================
def main():
    now_cn = bj_now()
    now_str = now_cn.strftime('%Y-%m-%d %H:%M:%S %Z')
    print("北京时间:", now_str, flush=True)
    print("触发方式:", GITHUB_EVENT or "local", flush=True)

    manual_run = (GITHUB_EVENT == "workflow_dispatch")
    if not (is_a_share_trading_time(now_cn) or FORCE_RUN or manual_run):
        print("当前非A股交易时间，跳过本次运行", flush=True)
        return

    if manual_run and not is_a_share_trading_time(now_cn):
        print("[手动触发] 当前非交易时间，仍强制执行以便测试", flush=True)

    t0 = time.time()
    base_dir = os.getcwd()

    if not GLOBAL_NAME_MAP:
        build_global_name_map(base_dir)

    print("Webhook:", "已配置" if DINGTALK_WEBHOOK else "未配置",
          "Secret:", "已配置" if DINGTALK_SECRET else "未配置", flush=True)

    print("生成主板代码...", flush=True)
    codes = build_all_main_board_codes()
    print(f"候选代码数: {len(codes)}", flush=True)

    print("拉取腾讯批量快照...", flush=True)
    snap = get_all_snapshots(codes)
    print(f"有效快照数: {len(snap)}，耗时 {time.time()-t0:.1f}s", flush=True)

    candidates = [v for v in snap.values() if rough_filter(v)]
    print(f"粗筛后候选: {len(candidates)}，耗时 {time.time()-t0:.1f}s", flush=True)

    if not candidates:
        print("粗筛后无候选", flush=True)
        if SEND_IF_EMPTY:
            send_dingtalk("无信号", f"### {DINGTALK_KEYWORD} {now_cn.strftime('%H:%M')}\n今日无选出标的")
        return

    all_signals = []
    ok = 0; done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(process_one, c): c for c in candidates}
        for fut in as_completed(futs):
            done += 1
            try:
                picks = fut.result()
                if picks is not None and len(picks):
                    all_signals.append(picks); ok += 1
            except Exception:
                pass
            if done % 50 == 0 or done == len(candidates):
                print(f"日线进度: {done}/{len(candidates)} 信号票:{ok} 耗时:{time.time()-t0:.1f}s", flush=True)

    print(f"计算完成，耗时 {time.time()-t0:.1f}s，信号票 {ok}", flush=True)

    if not all_signals:
        print("无信号", flush=True)
        if SEND_IF_EMPTY:
            send_dingtalk("无信号", f"### {DINGTALK_KEYWORD} {now_cn.strftime('%H:%M')}\n今日无选出标的")
        return

    result = pd.concat(all_signals, ignore_index=True)
    result = result[['date','code','name','close','换手率']].sort_values(['date','code'])
    result['code'] = result['code'].astype(str).str.zfill(6)
    result['date'] = pd.to_datetime(result['date'], errors='coerce').dt.strftime('%Y-%m-%d')
    result['name'] = result['name'].astype(str)
    result['选股记录时间'] = bj_now_str()

    result.to_csv('result_all.csv', index=False, encoding='utf-8-sig')
    merged, latest_df, latest_date = save_incremental(result, data_dir='data')
    latest_out = latest_df.copy()
    latest_out.to_csv('result_latest.csv', index=False, encoding='utf-8-sig')

    latest_codes = latest_df['code'].astype(str).str.zfill(6).unique().tolist()
    print(f"[名称补全] 仅对最新选出的 {len(latest_codes)} 只补全中文名...", flush=True)
    name_dict = ensure_names_for_codes(latest_codes, workers=IO_WORKERS)
    latest_df['name'] = latest_df['code'].astype(str).str.zfill(6).map(lambda c: name_dict.get(c, c)).astype(str)

    for path in [os.path.join('data', 'stock_pick_signals.csv'), 'result_all.csv']:
        if os.path.exists(path):
            hist = read_csv_auto(path)
            if hist is not None and not hist.empty:
                hist['code'] = hist['code'].astype(str).str.replace('\t', '').str.strip().str.zfill(6)
                if 'date' in hist.columns:
                    hist['date'] = hist['date'].astype(str).str.slice(0, 10)
                hist['name'] = hist['name'].astype(object)
                for c, nm in name_dict.items():
                    if nm and has_chinese(nm):
                        mask = hist['code'] == c
                        if mask.any():
                            hist.loc[mask, 'name'] = str(nm)
                hist['name'] = hist['name'].astype(str)
                hist.to_csv(path, index=False, encoding='utf-8-sig')

    latest_df.to_csv(os.path.join('data', 'stock_pick_latest.csv'), index=False, encoding='utf-8-sig')
    latest_df.to_csv('result_latest.csv', index=False, encoding='utf-8-sig')

    print(f"\n最新交易日 [{latest_date}] 选出 (共 {len(latest_df)} 只):", flush=True)
    for i, (_, r) in enumerate(latest_df.iterrows(), 1):
        print(f"{i:3d}. {r['code']}  {r['name']:<12s}  收盘:{float(r['close']):.2f}", flush=True)

    lines = [
        f"### {DINGTALK_KEYWORD}信号 · {latest_date} {now_cn.strftime('%H:%M')}",
        f"> 沪深主板非ST | 共 **{len(latest_df)}** 只｜北京时间 {bj_now_str()}",
        "",
        "| 代码 | 名称 | 现价/收盘 | 换手率 |",
        "|---|---|---|---|",
    ]
    for _, r in latest_df.iterrows():
        th = r['换手率']
        th_s = f"{float(th):.2f}%" if pd.notna(th) and float(th) < 1e6 else "-"
        lines.append(f"| {r['code']} | {r['name']} | {float(r['close']):.2f} | {th_s} |")
    lines.append("")
    lines.append("完整历史: 仓库 `data/stock_pick_signals.csv`")
    send_dingtalk(f"{latest_date} {now_cn.strftime('%H:%M')} 选股", "\n".join(lines))

    cutoff = latest_date
    print(f"\n并发分析 {len(latest_df)} 只选出标的...", flush=True)
    t1 = time.time()
    analysis_df = analyze_picks(latest_df, cutoff)
    print(f"分析完成，耗时 {time.time()-t1:.1f}s", flush=True)

    save_analysis_incremental(analysis_df, data_dir='data')
    analysis_df.to_csv('analysis_latest.csv', index=False, encoding='utf-8-sig')
    upsert_csv_incremental('analysis_all.csv', analysis_df, ['cutoff','code'])

    ana_md = build_analysis_markdown(analysis_df, cutoff)
    send_dingtalk(f"{cutoff} {now_cn.strftime('%H:%M')} 分析结论", ana_md)


# ============================================================
# 外层状态机主逻辑（等待开盘 → 每15分钟轮询 → 午休休眠 → 收盘退出）
# ============================================================
def _sleep_until(target_dt: datetime, max_chunk: int = 300, label: str = ""):
    """分段 sleep 到目标时间，便于日志输出和中断"""
    while True:
        now = bj_now()
        remain = (target_dt - now).total_seconds()
        if remain <= 0:
            return
        chunk = min(remain, max_chunk)
        print(f"[等待] {label} 还需 {remain:.0f}s（本次 sleep {chunk:.0f}s）", flush=True)
        time.sleep(chunk)


def loop_run():
    """
    行为规则：
    1) FORCE_RUN=1：强制单次执行 main() 后退出（不轮询，用于非交易时间测试）
    2) 手动触发 workflow_dispatch：
       - 若为交易日且未到15:00：直接进入状态机，按交易时段每15分钟自动运行直到收盘
       - 若为非交易日或已收盘：单次执行测试后退出
    3) cron自动触发 schedule：
       - 交易日：等待09:30开盘 → 每15分钟运行 → 11:30-13:00午休 → 15:00退出
       - 非交易日：立即退出
    """
    now = bj_now()
    print("===== 启动A股盘中轮询状态机 =====", flush=True)
    print(f"当前北京时间: {now:%Y-%m-%d %H:%M:%S}  (weekday={now.weekday()})", flush=True)
    print(f"FORCE_RUN={FORCE_RUN}  GITHUB_EVENT={GITHUB_EVENT or 'local'}", flush=True)

    base_dir = os.getcwd()
    build_global_name_map(base_dir)
    load_trade_date_set()

    # 1) 显式强制单次测试
    if FORCE_RUN:
        print("[FORCE_RUN=1] 单次执行 main() 后退出", flush=True)
        try:
            main()
        except Exception:
            traceback.print_exc()
        return

    # 2) 手动触发：非交易日或已收盘则单次测试退出；交易日盘中则进入轮询
    if GITHUB_EVENT == "workflow_dispatch":
        if is_trading_day(now.date()) and now.time() < dtime(15, 0):
            print("[手动触发-交易日盘中] 进入每15分钟轮询状态机直到收盘", flush=True)
        else:
            print("[手动触发-非交易时段] 单次执行 main() 测试后退出", flush=True)
            try:
                main()
            except Exception:
                traceback.print_exc()
            return

    # 3) 自动/cron 或手动交易日盘中：状态机循环
    while True:
        now = bj_now()
        d = now.date()
        t = now.time()

        if not is_trading_day(d):
            print(f"[{now:%Y-%m-%d %H:%M}] 非交易日（{d.isoformat()}），退出", flush=True)
            return

        if t >= dtime(15, 0):
            print(f"[{now:%Y-%m-%d %H:%M}] 已收盘，退出", flush=True)
            return

        if t < dtime(9, 30):
            target = now.replace(hour=9, minute=30, second=0, microsecond=0)
            _sleep_until(target, label="等待开盘 09:30")
            continue

        if dtime(11, 30) <= t < dtime(13, 0):
            target = now.replace(hour=13, minute=0, second=0, microsecond=0)
            _sleep_until(target, label="等待下午开盘 13:00")
            continue

        print(f"\n========== 轮询迭代开始 {now:%Y-%m-%d %H:%M:%S} ==========", flush=True)
        try:
            main()
        except Exception as e:
            print(f"⚠️本次选股迭代异常，继续下一轮：{e}", flush=True)
            traceback.print_exc()

        sleep_to = now + timedelta(minutes=15)
        close_dt = now.replace(hour=15, minute=0, second=0, microsecond=0)
        if sleep_to > close_dt:
            sleep_to = close_dt
        remain = (sleep_to - bj_now()).total_seconds()
        if remain > 0:
            print(f"本次完成，休眠 {remain:.0f}s 到 {sleep_to:%H:%M}...\n", flush=True)
            time.sleep(remain)


if __name__ == '__main__':
    try:
        loop_run()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
