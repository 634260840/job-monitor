# -*- coding: utf-8 -*-
"""
GitHub Actions 选股 + 钉钉推送（高速多线程版）
1. 腾讯批量行情接口拿全市场快照（1次HTTP，粗筛）
2. 粗筛后仅对候选票并发拉腾讯日线（20线程）
3. 完整通达信公式计算 + 钉钉 Markdown 推送
依赖: pandas, numpy, requests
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

# ============================================================
# 配置
# ============================================================
DINGTALK_WEBHOOK = os.environ.get("DINGTALK_WEBHOOK", "").strip()
DINGTALK_SECRET  = os.environ.get("DINGTALK_SECRET", "").strip()
DINGTALK_KEYWORD = os.environ.get("DINGTALK_KEYWORD", "选股").strip()
SEND_IF_EMPTY    = os.environ.get("SEND_IF_EMPTY", "1") == "1"

KEEP_BARS = 260
MAX_WORKERS = 20   # 并发线程数
TIMEOUT = 10

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0 Safari/537.36",
    "Referer": "https://gu.qq.com/"
}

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
# 1. 腾讯全市场批量快照（粗筛）
#    接口: http://qt.gtimg.cn/q=sh600000,sz000001,...
#    一次最多约 60~80 个代码，分批并发
# ============================================================
def build_all_main_board_codes():
    """按号段生成沪深主板候选代码（不依赖外部列表接口，0.1秒）"""
    codes = []
    # 沪主板 600000-605999
    for prefix in ('600', '601', '603', '605'):
        for i in range(1000):
            codes.append(f"{prefix}{i:03d}")
    # 深主板 000/001/002/003
    for prefix in ('000', '001', '002', '003'):
        for i in range(1000):
            codes.append(f"{prefix}{i:03d}")
    return codes

def to_tencent_symbol(code: str) -> str:
    return ('sh' if code.startswith('6') else 'sz') + code

def fetch_snapshot_batch(codes_batch):
    """腾讯批量快照，返回 {code: dict}"""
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
            code = key.split('_')[-1][2:]  # sh600000 -> 600000
            name = parts[1].strip()
            price = float(parts[3]) if parts[3] else 0.0
            pre_close = float(parts[4]) if parts[4] else 0.0
            pct = float(parts[32]) if len(parts) > 32 and parts[32] else 0.0
            vol_hand = float(parts[6]) if parts[6] else 0.0  # 手
            float_mv = float(parts[44]) if len(parts) > 44 and parts[44] else 0.0  # 亿
            turn = float(parts[38]) if len(parts) > 38 and parts[38] else 0.0  # 换手率
            out[code] = {
                'code': code, 'name': name, 'price': price,
                'pre_close': pre_close, 'pct': pct,
                'vol_hand': vol_hand, 'float_mv': float_mv, 'turn': turn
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
# 2. 腾讯日线（前复权）
#    https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param=sh600000,day,,,260,qfq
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
                # [date, open, close, high, low, volume(手)]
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
# 3. 粗筛规则（用快照先过滤大部分）
# ============================================================
def rough_filter(snap_item):
    name = snap_item['name']
    price = snap_item['price']
    pct = snap_item['pct']
    turn = snap_item['turn']
    float_mv = snap_item['float_mv']

    if price <= 2: return False
    if 'ST' in name.upper() or '退' in name: return False
    # 公式要求当天 C/REF(C,1)>1.015，即涨幅>1.5%
    if pct <= 1.5: return False
    # 换手 <8%
    if turn <= 0 or turn >= 8: return False
    # 流通市值过滤（剔除极小/极大，可放宽）
    if float_mv <= 10 or float_mv > 5000: return False
    return True

# ============================================================
# 4. 单票完整计算
# ============================================================
def process_one(snap_item):
    code = snap_item['code']
    name = snap_item['name']
    try:
        df = fetch_daily_tx(code)
        if df is None: return None
        # 腾讯 volume 单位是手 -> 转股用于换手，但公式里量比不受影响
        df['volume'] = df['volume'] * 100.0
        res = calc_signals(df, name, code, capital=0)
        picks = res[res['选股'] == True][['date','close','换手率']].copy()
        if len(picks) == 0: return None
        picks['code'] = code
        picks['name'] = name
        picks['换手率'] = snap_item['turn']  # 用快照实时换手
        return picks
    except Exception:
        return None

# ============================================================
# 5. 钉钉
# ============================================================
def send_dingtalk(title, markdown_text):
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
    payload = {"msgtype": "markdown",
               "markdown": {"title": f"{DINGTALK_KEYWORD} {title}", "text": markdown_text}}
    try:
        r = requests.post(url, data=json.dumps(payload),
                          headers={'Content-Type': 'application/json'}, timeout=15)
        resp = r.json()
        if resp.get('errcode') == 0: print("[钉钉] 发送成功")
        else: print(f"[钉钉] 发送失败: {resp}")
    except Exception as e:
        print(f"[钉钉] 异常: {e}")

# ============================================================
# 6. 主流程
# ============================================================
def main():
    t0 = time.time()
    print("时间:", datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
    print("Webhook 是否配置:", bool(DINGTALK_WEBHOOK), "Secret 是否配置:", bool(DINGTALK_SECRET))

    print("生成主板代码...")
    codes = build_all_main_board_codes()
    print(f"候选代码数: {len(codes)}")

    print("拉取腾讯批量快照...")
    snap = get_all_snapshots(codes)
    print(f"有效快照数: {len(snap)}，耗时 {time.time()-t0:.1f}s")

    # 粗筛
    candidates = [v for v in snap.values() if rough_filter(v)]
    print(f"粗筛后候选: {len(candidates)}，耗时 {time.time()-t0:.1f}s")

    if not candidates:
        print("粗筛后无候选")
        if SEND_IF_EMPTY:
            send_dingtalk("无信号", f"### {DINGTALK_KEYWORD}\n今日无选出标的")
        return

    # 并发拉日线 + 算指标
    all_signals = []
    ok = 0
    done = 0
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as ex:
        futs = {ex.submit(process_one, c): c for c in candidates}
        for fut in as_completed(futs):
            done += 1
            try:
                picks = fut.result()
                if picks is not None and len(picks):
                    all_signals.append(picks)
                    ok += 1
            except Exception:
                pass
            if done % 50 == 0 or done == len(candidates):
                print(f"日线进度: {done}/{len(candidates)} 信号票:{ok} 耗时:{time.time()-t0:.1f}s", flush=True)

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
        "| 代码 | 名称 | 收盘 | 换手率 |",
        "|---|---|---|---|",
    ]
    for _, r in latest_df.iterrows():
        th = r['换手率']
        th_s = f"{th:.2f}%" if pd.notna(th) else "-"
        lines.append(f"| {r['code']} | {r['name']} | {r['close']:.2f} | {th_s} |")
    lines.append("")
    lines.append("完整历史: Actions 产物 `result_all.csv`")
    send_dingtalk(f"{latest_date.strftime('%Y-%m-%d')} 选股", "\n".join(lines))

if __name__ == '__main__':
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
