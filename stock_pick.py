# -*- coding: utf-8 -*-
"""
通达信选股 + 极速并发扫描 + 仅最新票补中文名 + 并发分析 + 北京时间记录 + 递增去重存储 + 钉钉双消息
依赖: pip install pandas numpy requests akshare
"""
import os
import sys
import re
import time
import json
import hmac
import base64
import struct
import hashlib
import urllib.parse
import traceback
import numpy as np
import pandas as pd
import requests
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from datetime import timedelta, datetime, timezone

try:
    import akshare as ak
except Exception:
    ak = None

# ============================================================
# ★★★ 配置区 ★★★
# ============================================================
DINGTALK_WEBHOOK = "https://oapi.dingtalk.com/robot/send?access_token=f1b5f5d5e2efe419f5287ea436b2e69adef0bb41224a9fdcbb9698b213721a56"
DINGTALK_SECRET  = ""
DINGTALK_KEYWORD = "选股"
SEND_IF_EMPTY    = True

SCAN_WORKERS   = max(2, min(16, os.cpu_count() or 4))
IO_WORKERS     = min(16, (os.cpu_count() or 4) * 2)
PROGRESS_STEP  = 200

GLOBAL_NAME_MAP = {}
NAME_CSV_PATH = "stock_names_cache.csv"
BASE_DIR_G = "."

TDX_DAY_DTYPE = np.dtype([
    ('date', '<u4'),
    ('open', '<u4'),
    ('high', '<u4'),
    ('low', '<u4'),
    ('close', '<u4'),
    ('amount', '<f4'),
    ('volume', '<u4'),
    ('reserved', '<u4'),
])

# ============================================================
# 0. 北京时间工具
# ============================================================
def bj_now_str() -> str:
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d %H:%M:%S")

RUN_START_TIME = bj_now_str()
RUN_END_TIME = ""

# ============================================================
# 0.1 工具
# ============================================================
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

# ============================================================
# 0.15 递增去重写入（旧记录不修改，只追加新键）
# ============================================================
def normalize_key_df(df: pd.DataFrame, key_cols):
    if df is None or df.empty:
        return df
    df = df.copy()
    for k in key_cols:
        if k in df.columns:
            df[k] = df[k].astype(str).str.replace('\t', '').str.strip()
    for k in key_cols:
        if k in ('date', 'cutoff'):
            df[k] = df[k].astype(str).str.slice(0, 10)
    # 名称/代码列强制 object，避免 int64 污染
    for c in ('code', 'name', '负面标题', '异常信号', '主要风险'):
        if c in df.columns:
            df[c] = df[c].astype(str).replace({'nan': '', 'None': ''})
    return df

def upsert_csv_incremental(path: str, new_df: pd.DataFrame, key_cols: list):
    if new_df is None or new_df.empty:
        return 0, 0
    new_df = normalize_key_df(new_df, key_cols)

    old = None
    if os.path.exists(path):
        old = read_csv_auto(path)
        if old is not None and not old.empty:
            old = normalize_key_df(old, key_cols)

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

        old_keys = set(
            tuple(old[k].astype(str)) for k in key_cols
        ) if all(k in old.columns for k in key_cols) else set()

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

def write_latest_csv(path: str, latest_df: pd.DataFrame):
    if latest_df is None:
        return
    out = latest_df.copy()
    if 'code' in out.columns:
        out['code'] = out['code'].astype(str).str.replace('\t', '').str.strip().apply(lambda x: f"\t{x}")
    if 'name' in out.columns:
        out['name'] = out['name'].astype(str).replace({'nan': '', 'None': ''})
    out.to_csv(path, index=False, encoding='utf-8-sig')

# ============================================================
# 0.2 名称查询（多源联网兜底）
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
    for fn in (_ak_fetch_name, _http_fetch_name):
        nm = fn(c)
        if nm and has_chinese(nm):
            GLOBAL_NAME_MAP[c] = nm
            return nm
    return ""

def build_global_name_map(base_dir):
    global GLOBAL_NAME_MAP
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
                    print(f"[名称源] 本地 {fn}: 当前 {len(nmap)} 条", flush=True)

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
                print(f"[名称源] 缓存 {NAME_CSV_PATH}: 当前 {len(nmap)} 条", flush=True)

    if ak is not None and len(nmap) < 4000:
        try:
            df = ak.stock_info_a_code_name()
            if df is not None and not df.empty:
                c_code = find_col(df, ['code','代码'])
                c_name = find_col(df, ['name','名称'])
                if c_code and c_name:
                    for _, r in df.iterrows():
                        add(r[c_code], r[c_name])
                    print(f"[名称源] AKShare stock_info_a_code_name: 当前 {len(nmap)} 条", flush=True)
        except Exception as e:
            print(f"[名称源] AKShare 批量接口失败: {e}", flush=True)

    if nmap:
        try:
            cache_df = pd.DataFrame({'code': list(nmap.keys()), 'name': list(nmap.values())})
            cache_df.to_csv(cache_p, index=False, encoding='utf-8-sig')
            print(f"[名称源] 已写入缓存 {NAME_CSV_PATH} ({len(cache_df)}条)", flush=True)
        except Exception:
            pass

    GLOBAL_NAME_MAP = nmap
    print(f"[名称映射] 最终加载中文名称数量: {len(GLOBAL_NAME_MAP)}", flush=True)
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
        try:
            cache_df = pd.DataFrame({'code': list(GLOBAL_NAME_MAP.keys()),
                                     'name': list(GLOBAL_NAME_MAP.values())})
            cache_df.to_csv(os.path.join(BASE_DIR_G, NAME_CSV_PATH), index=False, encoding='utf-8-sig')
        except Exception:
            pass
    return {c: GLOBAL_NAME_MAP.get(c, c) for c in uniq}

# ============================================================
# 0.5 通达信 .day 极速读取
# ============================================================
def read_tdx_day(fp):
    size = os.path.getsize(fp)
    n = size // 32
    if n <= 0:
        return None
    take = min(n, 260)
    offset = (n - take) * 32
    try:
        with open(fp, 'rb') as f:
            f.seek(offset)
            buf = f.read(take * 32)
        arr = np.frombuffer(buf, dtype=TDX_DAY_DTYPE)
        if len(arr) == 0:
            return None
        date_s = arr['date'].astype(str)
        dt = pd.to_datetime(date_s, format='%Y%m%d', errors='coerce')
        df = pd.DataFrame({
            'date': dt,
            'open': arr['open'].astype('float64') / 100.0,
            'high': arr['high'].astype('float64') / 100.0,
            'low':  arr['low'].astype('float64')  / 100.0,
            'close': arr['close'].astype('float64') / 100.0,
            'volume': arr['volume'].astype('float64'),
        })
        df = df.dropna(subset=['date'])
        if df.empty:
            return None
        return df
    except Exception:
        return None

# ============================================================
# 1. 指标
# ============================================================
def SMA_fast(s, n, m=1):
    return s.ewm(alpha=m/n, adjust=False).mean()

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

# ============================================================
# 2. 主板过滤
# ============================================================
def is_main_board(code: str) -> bool:
    if not code or len(code) != 6 or not code.isdigit():
        return False
    return code.startswith(('600','601','603','605','000','001','002','003'))

# ============================================================
# 3. 指标计算
# ============================================================
def calc_signals(df, capital, net_profit, revenue, debt_ratio):
    C = df['close']; O = df['open']; H = df['high']; L = df['low']; V = df['volume']
    MA5, MA10 = MA(C,5), MA(C,10)
    MA20, MA30, MA60 = MA(C,20), MA(C,30), MA(C,60)

    llv9, hhv9 = LLV(L,9), HHV(H,9)
    rsv = (C - llv9) / (hhv9 - llv9).replace(0, np.nan) * 100
    K = SMA_fast(rsv, 3, 1)
    D = SMA_fast(K, 3, 1)
    J = 3*K - 2*D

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
        换手_ser = V / capital * 100
        换手 = 换手_ser < 8
    else:
        换手_ser = pd.Series(np.nan, index=C.index)
        换手 = pd.Series(True, index=C.index)

    KDJ = (K > D) & (J > REF(J,1)) & (K > 45) & (K < 88)

    cond = (财务 & 无闪崩 & 趋势 & 多头 & 发散 & 回踩 &
            企稳 & 乖离 & 量 & 换手 & KDJ).fillna(False)
    选股 = FILTER(cond, 10)

    return pd.DataFrame({
        'date': df['date'],
        'close': C,
        '换手率': 换手_ser,
        '选股': 选股.values
    })

# ============================================================
# 4. 读取日线
# ============================================================
def read_daily_quick(fp):
    try:
        if os.path.getsize(fp) < 64:
            return None
    except OSError:
        return None

    ext = os.path.splitext(fp)[1].lower()
    try:
        if ext == '.day':
            df = read_tdx_day(fp)
        elif ext in ('.parquet','.pq'):
            df = pd.read_parquet(fp)
        elif ext in ('.pkl','.pickle'):
            df = pd.read_pickle(fp)
        else:
            df = read_csv_auto(fp)
    except Exception:
        return None

    if df is None or len(df) == 0:
        return None
    df.columns = [str(c).strip().lower() for c in df.columns]

    if 'date' not in df.columns or 'close' not in df.columns:
        c_date  = find_col(df, ['datetime','trade_date','日期','交易日期','时间'])
        c_open  = find_col(df, ['open','开盘','开盘价','o'])
        c_high  = find_col(df, ['high','最高','最高价','h'])
        c_low   = find_col(df, ['low','最低','最低价','l'])
        c_close = find_col(df, ['close','收盘','收盘价','c'])
        c_vol   = find_col(df, ['volume','vol','成交量','v'])
        if c_date is None or c_close is None:
            return None
        df = pd.DataFrame({
            'date': pd.to_datetime(df[c_date], errors='coerce'),
            'open': pd.to_numeric(df[c_open], errors='coerce') if c_open else np.nan,
            'high': pd.to_numeric(df[c_high], errors='coerce') if c_high else np.nan,
            'low':  pd.to_numeric(df[c_low], errors='coerce')  if c_low  else np.nan,
            'close': pd.to_numeric(df[c_close], errors='coerce'),
            'volume': pd.to_numeric(df[c_vol], errors='coerce') if c_vol else 1.0,
        })
    df = df.dropna(subset=['date','close']).sort_values('date').reset_index(drop=True)
    if len(df) < 60:
        return None
    if len(df) > 260:
        df = df.iloc[-260:].reset_index(drop=True)
    return df

# ============================================================
# 5. 单票 worker（选股）
# ============================================================
def process_one(args):
    fp, code, fin_tuple = args
    try:
        df = read_daily_quick(fp)
        if df is None:
            return None
        capital, net_profit, revenue, debt_ratio = fin_tuple
        res = calc_signals(df, capital, net_profit, revenue, debt_ratio)
        picks = res[res['选股'] == True][['date','close','换手率']].copy()
        if len(picks) == 0:
            return None
        picks['code'] = code
        return picks
    except Exception:
        return None

# ============================================================
# 6. 收集主板日线
# ============================================================
def collect_daily_files(data_dir):
    files = []
    for root, _, fs in os.walk(data_dir):
        rlow = root.lower()
        if '\\bj' in rlow or '/bj' in rlow:
            continue
        if any(k in rlow for k in ['min','5m','15m','30m','60m','1m','分时']):
            continue
        for f in fs:
            low = f.lower()
            if not low.endswith(('.day','.csv','.parquet','.pkl')):
                continue
            if any(k in low for k in ['etf','lof','fund','index','bk','gn']):
                continue
            stem = os.path.splitext(f)[0]
            code = ''.join(ch for ch in stem if ch.isdigit())[-6:]
            if not is_main_board(code):
                continue
            files.append(os.path.join(root, f))
    return files

# ============================================================
# 7. 名称/财务表
# ============================================================
def load_meta_tables(base_dir):
    name_map = dict(GLOBAL_NAME_MAP)
    fin_map = {}
    for fn in ['stock_meta.csv', 'stock_name.csv', '名称.csv', '股票列表.csv']:
        p = os.path.join(base_dir, fn)
        if os.path.exists(p):
            df = read_csv_auto(p)
            if df is not None:
                df.columns = [str(c).strip().lower() for c in df.columns]
                c_code = find_col(df, ['code','代码','ts_code','symbol'])
                c_name = find_col(df, ['name','名称','股票名称'])
                c_cap  = find_col(df, ['capital','流通股本','circulating_shares'])
                c_np   = find_col(df, ['net_profit','净利润'])
                c_rev  = find_col(df, ['revenue','营业收入'])
                c_debt = find_col(df, ['debt_ratio','资产负债率'])
                for _, r in df.iterrows():
                    code = ''.join(ch for ch in str(r[c_code]) if ch.isdigit())[-6:].zfill(6) if c_code else ''
                    if c_code and c_name:
                        nm = str(r[c_name]).strip()
                        if not is_bad_name(nm, code) and has_chinese(nm):
                            name_map[code] = nm
                    fin_map[code] = (
                        safe_float(r[c_cap]) if c_cap else 0,
                        safe_float(r[c_np]) if c_np else 1,
                        safe_float(r[c_rev]) if c_rev else 1,
                        safe_float(r[c_debt]) if c_debt else 50,
                    )
                print(f"已加载元数据: {fn} ({len(df)}行)", flush=True)
    return name_map, fin_map

# ============================================================
# 7.5 单票结论卡分析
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

def build_analysis_markdown(analysis_df, latest_date):
    lines = [
        f"### {DINGTALK_KEYWORD}·分析结论 · {latest_date}",
        f"> 共 **{len(analysis_df)}** 只（缺失项已剔除）｜北京时间 {bj_now_str()}",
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
                ev.append(f"{label} {v:.2f}{suf}")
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
# 8. 钉钉推送
# ============================================================
def send_dingtalk(title: str, markdown_text: str):
    if "你的TOKEN" in DINGTALK_WEBHOOK:
        print("[钉钉] Webhook 未配置，跳过发送", flush=True)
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
                          headers={'Content-Type': 'application/json'}, timeout=10)
        resp = r.json()
        if resp.get('errcode') == 0:
            print("[钉钉] 发送成功", flush=True)
        else:
            print(f"[钉钉] 发送失败: {resp}", flush=True)
    except Exception as e:
        print(f"[钉钉] 异常: {e}", flush=True)

# ============================================================
# 9. 主流程
# ============================================================
def run_scan(data_dir, out_latest, out_all, base_dir):
    global BASE_DIR_G, RUN_START_TIME, RUN_END_TIME
    BASE_DIR_G = base_dir
    RUN_START_TIME = bj_now_str()
    t0 = time.time()
    print(f"[运行开始] 北京时间: {RUN_START_TIME}", flush=True)

    files = collect_daily_files(data_dir)
    print(f"沪深主板日线文件数: {len(files)}", flush=True)
    if not files:
        print("无主板日线文件", flush=True)
        return

    build_global_name_map(base_dir)
    name_map, fin_map = load_meta_tables(base_dir)
    for c, n in GLOBAL_NAME_MAP.items():
        if has_chinese(n):
            name_map[c] = n

    all_signals = []
    done = 0; ok = 0
    n_workers = SCAN_WORKERS
    print(f"[并发] 扫描进程数: {n_workers}（一次性提交）", flush=True)

    tasks = []
    for fp in files:
        stem = os.path.splitext(os.path.basename(fp))[0]
        code = ''.join(ch for ch in stem if ch.isdigit())[-6:]
        nm = name_map.get(code, '')
        if nm and ('ST' in str(nm).upper() or '退' in str(nm)):
            continue
        ft = fin_map.get(code, (0, 1, 1, 50))
        tasks.append((fp, code, ft))

    print(f"[过滤] 排除ST后待扫描: {len(tasks)}", flush=True)

    with ProcessPoolExecutor(max_workers=n_workers) as ex:
        futures = [ex.submit(process_one, t) for t in tasks]
        for fut in as_completed(futures):
            done += 1
            try:
                picks = fut.result()
                if picks is not None and len(picks):
                    all_signals.append(picks)
                    ok += 1
            except Exception:
                pass
            if done % PROGRESS_STEP == 0 or done == len(tasks):
                elapsed = time.time() - t0
                speed = done / elapsed if elapsed > 0 else 1e-9
                print(f"进度: {done}/{len(tasks)}  信号票: {ok}  耗时: {elapsed:.1f}s  速度: {speed:.1f}文件/s", flush=True)

    print(f"\n扫描完成，耗时 {time.time()-t0:.1f}s，信号票 {ok}", flush=True)

    if not all_signals:
        RUN_END_TIME = bj_now_str()
        if SEND_IF_EMPTY:
            send_dingtalk("无信号", f"### {DINGTALK_KEYWORD}\n今日无选出标的\n\n运行时间: {RUN_START_TIME} ~ {RUN_END_TIME}")
        print(f"[运行结束] 北京时间: {RUN_END_TIME}", flush=True)
        return

    result = pd.concat(all_signals, ignore_index=True)
    result = result[['date','code','close','换手率']].sort_values(['date','code'])
    result['code'] = result['code'].astype(str).str.zfill(6)
    result['date'] = pd.to_datetime(result['date']).dt.strftime('%Y-%m-%d')

    # 全历史先用缓存映射（不联网），补不到就留代码
    result['name'] = result['code'].map(lambda c: GLOBAL_NAME_MAP.get(c, c))
    result['选股记录时间'] = bj_now_str()
    result = result[['date','code','name','close','换手率','选股记录时间']]
    result['name'] = result['name'].astype(str)

    added_all, skipped_all = upsert_csv_incremental(out_all, result, ['date','code'])
    print(f"全历史信号递增保存: {out_all} (新增{added_all}条, 已存在跳过{skipped_all}条)", flush=True)

    # ===== 先取出最新交易日的选出票，只对这些补中文名 =====
    latest_date = result['date'].max()
    latest_df = result[result['date'] == latest_date].sort_values('code').copy()
    latest_codes = latest_df['code'].unique().tolist()
    print(f"[名称补全] 仅对最新交易日选出的 {len(latest_codes)} 只补全中文名...", flush=True)
    name_dict = ensure_names_for_codes(latest_codes, workers=IO_WORKERS)
    latest_df['name'] = latest_df['code'].map(lambda c: name_dict.get(c, c)).astype(str)
    latest_df['选股记录时间'] = bj_now_str()

    bad_cnt = latest_df['name'].apply(lambda x: is_bad_name(x, '')).sum()
    if bad_cnt:
        print(f"[警告] 最新选出票仍有 {bad_cnt} 只名称异常: "
              f"{latest_df[latest_df['name'].apply(lambda x: is_bad_name(x, ''))]['code'].tolist()}", flush=True)

    # 回填全历史表名称：强制 name 列为 object，避免 int64 报错
    if os.path.exists(out_all):
        hist = read_csv_auto(out_all)
        if hist is not None and not hist.empty:
            hist['code'] = hist['code'].astype(str).str.replace('\t', '').str.strip().str.zfill(6)
            hist['date'] = hist['date'].astype(str).str.slice(0, 10)
            hist['name'] = hist['name'].astype(object)   # ★ 关键修复
            for c, nm in name_dict.items():
                if nm and has_chinese(nm):
                    mask = hist['code'] == c
                    if mask.any():
                        hist.loc[mask, 'name'] = str(nm)
            hist['name'] = hist['name'].astype(str)
            hist.to_csv(out_all, index=False, encoding='utf-8-sig')

    write_latest_csv(out_latest, latest_df[['date','code','name','close','换手率','选股记录时间']])

    print("\n" + "="*60, flush=True)
    print(f"最新交易日 [{latest_date}] 选出 (共 {len(latest_df)} 只):", flush=True)
    for i, (_, r) in enumerate(latest_df.iterrows(), 1):
        print(f"{i:3d}. {r['code']}  {r['name']:<12s}  收盘:{r['close']:.2f}", flush=True)

    lines = [
        f"### {DINGTALK_KEYWORD}信号 · {latest_date}",
        f"> 主板非ST | 共 **{len(latest_df)}** 只｜北京时间 {RUN_START_TIME}",
        "",
        "| 代码 | 名称 | 收盘 | 换手率 |",
        "|---|---|---|---|",
    ]
    for _, r in latest_df.iterrows():
        th = r['换手率']
        th_s = f"{th:.2f}%" if pd.notna(th) and th < 1e6 else "-"
        lines.append(f"| {r['code']} | {r['name']} | {r['close']:.2f} | {th_s} |")
    lines.append("")
    lines.append("完整历史: `result_all.csv`")
    send_dingtalk(f"{latest_date} 选股", "\n".join(lines))

    cutoff = latest_date
    print(f"\n并发分析 {len(latest_df)} 只选出标的...", flush=True)
    t1 = time.time()
    analysis_df = analyze_picks(latest_df, cutoff)
    print(f"分析完成，耗时 {time.time()-t1:.1f}s", flush=True)

    ana_latest_path = os.path.join(base_dir, 'analysis_latest.csv')
    ana_all_path = os.path.join(base_dir, 'analysis_all.csv')

    ana_cols = ['cutoff','code','name','结论','ROE','现金流/净利润','营收增速','利润增速',
                '资产负债率','PE','PB','PE历史分位','负面条数','负面标题','异常信号',
                '主要风险','置信度','分析时间']
    analysis_df = analysis_df.reindex(columns=[c for c in ana_cols if c in analysis_df.columns] +
                                      [c for c in analysis_df.columns if c not in ana_cols])
    if 'name' in analysis_df.columns:
        analysis_df['name'] = analysis_df['name'].astype(str)

    ana_latest_out = analysis_df.copy()
    ana_latest_out['code'] = ana_latest_out['code'].astype(str).apply(lambda x: f"\t{x}")
    ana_latest_out.to_csv(ana_latest_path, index=False, encoding='utf-8-sig')

    added_ana, skipped_ana = upsert_csv_incremental(ana_all_path, analysis_df, ['cutoff','code'])
    print(f"分析结果递增保存: {ana_latest_path} / {ana_all_path} (新增{added_ana}条, 已存在跳过{skipped_ana}条)", flush=True)

    ana_md = build_analysis_markdown(analysis_df, cutoff)
    send_dingtalk(f"{cutoff} 分析结论", ana_md)

    RUN_END_TIME = bj_now_str()
    print(f"[运行结束] 北京时间: {RUN_END_TIME}", flush=True)

# ============================================================
# 10. 入口
# ============================================================
if __name__ == '__main__':
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))
    print("脚本目录:", BASE_DIR, flush=True)

    DATA_DIR = None
    for cand in (os.path.join(BASE_DIR,'data','tdx'),
                 os.path.join(BASE_DIR,'data'),
                 os.path.join(BASE_DIR,'cache_qfq'),
                 os.path.join(BASE_DIR,'cache_all'),
                 os.path.join(BASE_DIR,'cache')):
        if os.path.isdir(cand) and collect_daily_files(cand):
            DATA_DIR = cand
            break

    if not DATA_DIR:
        print("未找到主板日线数据目录", flush=True)
        if sys.stdout.isatty(): input("按回车退出...")
        sys.exit(0)

    OUT_LATEST = os.path.join(BASE_DIR, 'result_latest.csv')
    OUT_ALL    = os.path.join(BASE_DIR, 'result_all.csv')
    print("数据目录:", DATA_DIR, flush=True)
    print("输出最新:", OUT_LATEST, flush=True)
    print("输出全历史:", OUT_ALL, flush=True)

    try:
        run_scan(DATA_DIR, OUT_LATEST, OUT_ALL, BASE_DIR)
    except Exception:
        traceback.print_exc()

    if sys.stdout.isatty():
        input("完成，按回车退出...")
