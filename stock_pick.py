# -*- coding: utf-8 -*-
"""
GitHub Actions 在线选股 + 钉钉推送（避开东方财富限流版）
数据源: 新浪/腾讯 (akshare)
- 股票列表: stock_info_a_code_name / stock_zh_a_spot (新浪)
- 日线: stock_zh_a_daily (新浪) 或 stock_zh_a_hist_tx (腾讯)
筛选: 仅沪深主板非ST
"""
import os
import sys
import time
import json
import hmac
import base64
import random
import hashlib
import urllib.parse
import traceback
from datetime import datetime

import numpy as np
import pandas as pd
import requests
import akshare as ak
from concurrent.futures import ThreadPoolExecutor, as_completed

# ============================================================
# 配置
# ============================================================
DINGTALK_WEBHOOK = os.environ.get("DINGTALK_WEBHOOK", "").strip()
DINGTALK_SECRET  = os.environ.get("DINGTALK_SECRET", "").strip()
DINGTALK_KEYWORD = os.environ.get("DINGTALK_KEYWORD", "选股").strip()
SEND_IF_EMPTY    = os.environ.get("SEND_IF_EMPTY", "1") == "1"

KEEP_BARS = 260
MAX_WORKERS = 6   # 降低并发防限流

# ============================================================
# 指标函数（同前）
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

def is_main_board(code: str) -> bool:
    if not code or len(code) != 6 or not code.isdigit():
        return False
    return code.startswith(('600','601','603','605','000','001','002','003'))

# ============================================================
# 指标计算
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
# 股票列表：多源兜底，避开东财 push2
# ============================================================
def get_stock_list():
    # 源1: 新浪 stock_info_a_code_name（代码+名称）
    try:
        df = ak.stock_info_a_code_name()
        if df is not None and not df.empty:
            df = df.rename(columns={'code':'code','name':'name'})
            df['code'] = df['code'].astype(str).str.zfill(6)
            df = df[df['code'].apply(is_main_board)]
            df['name_u'] = df['name'].astype(str).str.upper()
            df = df[~df['name_u'].str.contains('ST', na=False)]
            df = df[~df['name_u'].str.contains('退', na=False)]
            if len(df) > 500:
                print(f"[列表] 新浪源成功: {len(df)} 只主板非ST")
                return df[['code','name']].drop_duplicates()
    except Exception as e:
        print(f"[列表] 新浪 stock_info_a_code_name 失败: {e}")

    # 源2: 东财 spot（可能限流，放后面兜底）
    try:
        df = ak.stock_zh_a_spot_em()
        if df is not None and not df.empty:
            df = df.rename(columns={'代码':'code','名称':'name'})
            df['code'] = df['code'].astype(str).str.zfill(6)
            df = df[df['code'].apply(is_main_board)]
            df['name_u'] = df['name'].astype(str).str.upper()
            df = df[~df['name_u'].str.contains('ST', na=False)]
            df = df[~df['name_u'].str.contains('退', na=False)]
            print(f"[列表] 东财源成功: {len(df)} 只")
            return df[['code','name']].drop_duplicates()
    except Exception as e:
        print(f"[列表] 东财源失败: {e}")

    return pd.DataFrame(columns=['code','name'])

# ============================================================
# 日线：优先新浪，失败转腾讯
# ============================================================
def fetch_daily_sina(code: str):
    # 新浪日线需要带市场前缀 sh/sz
    symbol = ('sh' if code.startswith('6') else 'sz') + code
    df = ak.stock_zh_a_daily(symbol=symbol, adjust="qfq")
    if df is None or df.empty:
        return None
    # 新浪返回列: date open high low close volume amount outstanding_share turnover
    if 'date' not in df.columns:
        return None
    out = pd.DataFrame({
        'date': pd.to_datetime(df['date'], errors='coerce'),
        'open': pd.to_numeric(df['open'], errors='coerce'),
        'high': pd.to_numeric(df['high'], errors='coerce'),
        'low':  pd.to_numeric(df['low'], errors='coerce'),
        'close': pd.to_numeric(df['close'], errors='coerce'),
        'volume': pd.to_numeric(df['volume'], errors='coerce'),
    }).dropna(subset=['date','close']).sort_values('date').reset_index(drop=True)
    return out

def fetch_daily_tx(code: str):
    symbol = ('sh' if code.startswith('6') else 'sz') + code
    df = ak.stock_zh_a_hist_tx(symbol=symbol, adjust="qfq")
    if df is None or df.empty:
        return None
    # 腾讯返回: date open close high low amount
    out = pd.DataFrame({
        'date': pd.to_datetime(df['date'], errors='coerce'),
        'open': pd.to_numeric(df['open'], errors='coerce'),
        'high': pd.to_numeric(df['high'], errors='coerce'),
        'low':  pd.to_numeric(df['low'], errors='coerce'),
        'close': pd.to_numeric(df['close'], errors='coerce'),
        'volume': pd.to_numeric(df.get('amount', 0), errors='coerce'),
    }).dropna(subset=['date','close']).sort_values('date').reset_index(drop=True)
    return out

def fetch_daily(code: str):
    time.sleep(random.uniform(0.1, 0.3))  # 防限流
    for fn in (fetch_daily_sina, fetch_daily_tx):
        try:
            out = fn(code)
            if out is not None and len(out) >= 60:
                if len(out) > KEEP_BARS:
                    out = out.iloc[-KEEP_BARS:].reset_index(drop=True)
                return out
        except Exception:
            time.sleep(random.uniform(0.3, 0.8))
            continue
    return None

# ============================================================
# 单票处理
# ============================================================
def process_one(code_name):
    code, name = code_name
    try:
        df = fetch_daily(code)
        if df is None:
            return None
        res = calc_signals(df, name, code, capital=0)
        picks = res[res['选股'] == True][['date','close','换手率']].copy()
        if len(picks) == 0:
            return None
        picks['code'] = code
        picks['name'] = name
        return picks
    except Exception:
        return None

# ============================================================
# 钉钉
# ============================================================
def send_dingtalk(title: str, markdown_text: str):
    if not DINGTALK_WEBHOOK:
        print("[钉钉] 未配置 DINGTALK_WEBHOOK，跳过")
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

    payload = {
        "msgtype": "markdown",
        "markdown": {
            "title": f"{DINGTALK_KEYWORD} {title}",
            "text": markdown_text
        }
    }
    try:
        r = requests.post(url, data=json.dumps(payload),
                          headers={'Content-Type': 'application/json'}, timeout=15)
        resp = r.json()
        if resp.get('errcode') == 0:
            print("[钉钉] 发送成功")
        else:
            print(f"[钉钉] 发送失败: {resp}")
    except Exception as e:
        print(f"[钉钉] 异常: {e}")

# ============================================================
# 主流程
# ============================================================
def main():
    t0 = time.time()
    print("时间:", datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
    stocks = get_stock_list()
    print(f"主板非ST股票数: {len(stocks)}")
    if stocks.empty:
        print("股票列表为空，退出")
        send_dingtalk("失败", "### 选股\n股票列表拉取失败（接口限流），本次跳过")
        return

    pairs = list(stocks[['code','name']].itertuples(index=False, name=None))
    all_signals = []
    done = 0; ok = 0

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futures = {ex.submit(process_one, p): p for p in pairs}
        for fut in as_completed(futures):
            done += 1
            try:
                picks = fut.result()
                if picks is not None and len(picks):
                    all_signals.append(picks)
                    ok += 1
            except Exception:
                pass
            if done % 200 == 0 or done == len(pairs):
                print(f"进度: {done}/{len(pairs)} 信号票: {ok} 耗时: {time.time()-t0:.1f}s", flush=True)

    print(f"扫描完成，耗时 {time.time()-t0:.1f}s，信号票 {ok}")

    if not all_signals:
        print("无信号")
        if SEND_IF_EMPTY:
            send_dingtalk("无信号", f"### {DINGTALK_KEYWORD}\n今日无选出标的")
        return

    result = pd.concat(all_signals, ignore_index=True)
    result = result[['date','code','name','close','换手率']].sort_values(['date','code'])
    result.to_csv('result_all.csv', index=False, encoding='utf-8-sig')

    latest_date = result['date'].max()
    latest_df = result[result['date'] == latest_date].sort_values('code')
    latest_df.to_csv('result_latest.csv', index=False, encoding='utf-8-sig')

    print("\n" + "="*60)
    print(f"最新交易日 [{latest_date.strftime('%Y-%m-%d')}] 选出 (共 {len(latest_df)} 只):")
    for i, (_, r) in enumerate(latest_df.iterrows(), 1):
        print(f"{i:3d}. {r['code']}  {r['name']:<12s}  收盘:{r['close']:.2f}")

    lines = [
        f"### {DINGTALK_KEYWORD}信号 · {latest_date.strftime('%Y-%m-%d')}",
        f"> 沪深主板非ST | 共 **{len(latest_df)}** 只",
        "",
        "| 代码 | 名称 | 收盘 |",
        "|---|---|---|",
    ]
    for _, r in latest_df.iterrows():
        lines.append(f"| {r['code']} | {r['name']} | {r['close']:.2f} |")
    lines.append("")
    lines.append("完整历史: Actions 产物 `result_all.csv`")
    send_dingtalk(f"{latest_date.strftime('%Y-%m-%d')} 选股", "\n".join(lines))

if __name__ == '__main__':
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
