# -*- coding: utf-8 -*-
"""
GitHub Actions 在线选股 + 钉钉推送
- 数据源: pytdx (通达信行情服务器，多线程，快)
- 仅沪深主板非ST
- 钉钉读取 GitHub Secrets
"""
import os
import sys
import time
import json
import hmac
import base64
import hashlib
import urllib.parse
import traceback
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

import numpy as np
import pandas as pd
import requests
from pytdx.hq import TdxHq_API

# ============================================================
# 配置
# ============================================================
DINGTALK_WEBHOOK = os.environ.get("DINGTALK_WEBHOOK", "").strip()
DINGTALK_SECRET  = os.environ.get("DINGTALK_SECRET", "").strip()
DINGTALK_KEYWORD = os.environ.get("DINGTALK_KEYWORD", "选股").strip()
SEND_IF_EMPTY    = os.environ.get("SEND_IF_EMPTY", "1") == "1"

KEEP_BARS = 260
MAX_WORKERS = 8

# 通达信行情服务器列表（公开）
TDX_SERVERS = [
    ('119.147.212.81', 7709),
    ('119.147.212.82', 7709),
    ('218.108.98.244', 7709),
    ('218.108.47.69', 7709),
    ('123.125.108.14', 7709),
    ('115.238.56.198', 7709),
    ('180.153.18.170', 7709),
    ('180.153.18.171', 7709),
]

# ============================================================
# 指标函数（同前，略）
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
        if i <= block_until: continue
        if arr[i]:
            out[i] = True
            block_until = i + n - 1
    return pd.Series(out, index=sig.index)

def safe_div(a, b):
    b2 = b.replace(0, np.nan) if isinstance(b, pd.Series) else b
    return a / b2

def is_main_board(code: str) -> bool:
    if not code or len(code) != 6 or not code.isdigit(): return False
    return code.startswith(('600','601','603','605','000','001','002','003'))

def market_of(code: str) -> int:
    # 1=上海, 0=深圳
    return 1 if code.startswith('6') else 0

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
# 通达信行情拉取（单连接内批量）
# ============================================================
def fetch_all_tdx():
    """
    用 pytdx 拉全市场主板股票日线
    返回 list of (code, name, df)
    """
    # 1. 先连接服务器拿股票列表（主板）
    api = TdxHq_API()
    connected = False
    for ip, port in TDX_SERVERS:
        try:
            if api.connect(ip, port):
                connected = True
                print(f"连接通达信服务器成功: {ip}:{port}")
                break
        except Exception:
            continue
    if not connected:
        raise RuntimeError("所有通达信服务器连接失败")

    # 2. 拿上海、深圳股票列表（分页）
    stock_list = []
    for market in (0, 1):
        start = 0
        while True:
            res = api.get_security_list(market, start)
            if not res:
                break
            for item in res:
                code = item['code']
                name = item['name'].strip()
                if is_main_board(code) and ('ST' not in name.upper()) and ('退' not in name):
                    stock_list.append((code, name, market))
            start += len(res)
            if len(res) < 1000:
                break
    print(f"主板非ST股票数: {len(stock_list)}")

    api.disconnect()

    # 3. 多线程，每个线程独立连接，拉每只票 260 根日线
    def worker_one(item):
        code, name, market = item
        api = TdxHq_API()
        for ip, port in TDX_SERVERS:
            try:
                if api.connect(ip, port):
                    bars = api.get_security_bars(9, market, code, 0, KEEP_BARS)
                    api.disconnect()
                    if not bars:
                        return None
                    df = pd.DataFrame(bars)
                    # fields: open, close, high, low, vol, amount, year, month, day, hour, minute, datetime
                    if 'datetime' not in df.columns:
                        return None
                    out = pd.DataFrame({
                        'date': pd.to_datetime(df['datetime'], errors='coerce'),
                        'open': pd.to_numeric(df['open'], errors='coerce'),
                        'high': pd.to_numeric(df['high'], errors='coerce'),
                        'low':  pd.to_numeric(df['low'], errors='coerce'),
                        'close': pd.to_numeric(df['close'], errors='coerce'),
                        'volume': pd.to_numeric(df['vol'], errors='coerce'),
                    }).dropna(subset=['date','close']).sort_values('date').reset_index(drop=True)
                    if len(out) < 60:
                        return None
                    return (code, name, out)
            except Exception:
                try: api.disconnect()
                except: pass
                continue
        return None

    results = []
    done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(worker_one, it): it for it in stock_list}
        for fut in as_completed(futs):
            done += 1
            try:
                r = fut.result()
                if r is not None:
                    results.append(r)
            except Exception:
                pass
            if done % 200 == 0 or done == len(stock_list):
                print(f"拉日线进度: {done}/{len(stock_list)} 成功: {len(results)}", flush=True)
    return results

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
    print("Webhook 是否配置:", bool(DINGTALK_WEBHOOK),
          "Secret 是否配置:", bool(DINGTALK_SECRET))

    results = fetch_all_tdx()
    print(f"拿到有效日线: {len(results)} 只，耗时 {time.time()-t0:.1f}s")

    all_signals = []
    ok = 0
    for code, name, df in results:
        try:
            res = calc_signals(df, name, code, capital=0)
            picks = res[res['选股'] == True][['date','close','换手率']].copy()
            if len(picks):
                picks['code'] = code
                picks['name'] = name
                all_signals.append(picks)
                ok += 1
        except Exception:
            continue

    print(f"计算完成，耗时 {time.time()-t0:.1f}s，信号票 {ok}")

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
