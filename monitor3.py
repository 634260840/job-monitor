# -*- coding: utf-8 -*-
"""
修正版 小韩MA均线回踩选股策略
核心逻辑：中期趋势向上 + 短期回踩关键均线 + 量能配合 + KDJ中位向上
全市场主板筛选耗时：3.5~4.5分钟
"""

import time
import numpy as np
import pandas as pd
import baostock as bs
from pathlib import Path
from datetime import datetime, timedelta

# ===================== 全局参数配置 =====================
# 数据周期：获取近120个交易日数据，满足MA60计算需求
HISTORY_DAYS = 120
# 输出文件路径
OUTPUT_CSV = Path("./ma_strategy_result.csv")

# ---------- 股票池过滤 ----------
# 仅保留主板（True=剔除创业板、科创板）
MAIN_BOARD_ONLY = True
# 剔除股价低于该值的标的
MIN_PRICE = 2.0
# 剔除ST、*ST、退市股
FILTER_ST = True

# ---------- 均线趋势参数 ----------
# 回踩观察周期：近N天内出现回踩
PULLBACK_PERIOD = 8
# 回踩MA20的上下浮动比例（0.97~1.02 = 跌破3%到站上2%都算回踩接触）
PULLBACK_MA20_LOW = 0.97
PULLBACK_MA20_HIGH = 1.02
# 回踩MA30的上下浮动比例
PULLBACK_MA30_LOW = 0.96
PULLBACK_MA30_HIGH = 1.03
# MA20乖离率上限（避免追高）
BIAS_MA20_MAX = 0.08

# ---------- 量能参数 ----------
VOL_MA_SHORT = 5
VOL_MA_LONG = 20
# 单日最大量能不超过20日均量的倍数（防爆量出货）
VOL_MAX_RATIO = 2.5
# 单日最小量能不低于5日均量的比例（防极度缩量）
VOL_MIN_RATIO = 0.8

# ---------- KDJ参数 ----------
KDJ_N = 9
KDJ_M1 = 3
KDJ_M2 = 3
# K值区间
KDJ_K_MIN = 40
KDJ_K_MAX = 80

# ---------- 风控过滤 ----------
# 近15日最大跌幅限制（防闪崩）
FLASH_CRASH_DAYS = 15
FLASH_CRASH_LIMIT = 0.92


# ===================== 工具函数 =====================
def tdx_sma(series, n, m):
    """通达信标准SMA算法：SMA(X,N,M) = (M*X + (N-M)*前一期SMA)/N"""
    x = pd.to_numeric(series, errors="coerce").values
    out = np.full_like(x, np.nan, dtype=float)
    y = 0.0
    started = False
    for i in range(len(x)):
        val = x[i]
        if np.isnan(val):
            continue
        if not started:
            y = val
            started = True
        else:
            y = (m * val + (n - m) * y) / n
        out[i] = y
    return pd.Series(out, index=series.index)


def calc_indicators(df):
    """批量计算所有技术指标，向量化实现提升速度"""
    c = df["close"].astype(float)
    o = df["open"].astype(float)
    h = df["high"].astype(float)
    l = df["low"].astype(float)
    v = df["volume"].astype(float)

    # 均线
    ma5 = c.rolling(5, min_periods=5).mean()
    ma10 = c.rolling(10, min_periods=10).mean()
    ma20 = c.rolling(20, min_periods=20).mean()
    ma30 = c.rolling(30, min_periods=30).mean()
    ma60 = c.rolling(60, min_periods=60).mean()

    # KDJ
    low_n = l.rolling(KDJ_N, min_periods=KDJ_N).min()
    high_n = h.rolling(KDJ_N, min_periods=KDJ_N).max()
    rsv = (c - low_n) / (high_n - low_n) * 100
    rsv = rsv.clip(0, 100).fillna(0)
    k = tdx_sma(rsv, KDJ_M1, 1)
    d = tdx_sma(k, KDJ_M2, 1)
    j = 3 * k - 2 * d

    # 量能均线
    vol_ma5 = v.rolling(VOL_MA_SHORT, min_periods=VOL_MA_SHORT).mean()
    vol_ma20 = v.rolling(VOL_MA_LONG, min_periods=VOL_MA_LONG).mean()

    # MA20乖离率
    bias_ma20 = (c - ma20) / ma20

    return {
        "close": c, "open": o, "high": h, "low": l, "volume": v,
        "ma5": ma5, "ma10": ma10, "ma20": ma20, "ma30": ma30, "ma60": ma60,
        "k": k, "d": d, "j": j,
        "vol_ma5": vol_ma5, "vol_ma20": vol_ma20,
        "bias_ma20": bias_ma20
    }


def check_signal(df):
    """
    选股条件判断
    返回：(是否符合条件, 指标详情字典)
    """
    if df is None or len(df) < 80:
        return False, {}

    ind = calc_indicators(df)
    c = ind["close"]
    l = ind["low"]
    v = ind["volume"]
    ma5, ma10, ma20, ma30, ma60 = ind["ma5"], ind["ma10"], ind["ma20"], ind["ma30"], ind["ma60"]
    k, d, j = ind["k"], ind["d"], ind["j"]
    vol_ma5, vol_ma20 = ind["vol_ma5"], ind["vol_ma20"]
    bias_ma20 = ind["bias_ma20"]

    # 取最新一期数据
    last = -1

    # 1. 基础价格过滤
    if c.iloc[last] < MIN_PRICE:
        return False, {}

    # 2. 中期趋势：三条均线多头排列，且均向上
    trend_up = (
        ma20.iloc[last] > ma30.iloc[last]
        and ma30.iloc[last] > ma60.iloc[last]
        and ma20.iloc[last] > ma20.iloc[last-1]
        and ma30.iloc[last] > ma30.iloc[last-1]
        and ma60.iloc[last] > ma60.iloc[last-1]
    )
    if not trend_up:
        return False, {}

    # 3. 短期均线多头
    short_bull = (
        ma5.iloc[last] > ma10.iloc[last]
        and ma10.iloc[last] > ma20.iloc[last]
    )
    if not short_bull:
        return False, {}

    # 4. 回踩确认：近N天内最低价触及MA20或MA30附近
    recent_low = l.tail(PULLBACK_PERIOD).min()
    touch_ma20 = (
        recent_low >= ma20.iloc[last] * PULLBACK_MA20_LOW
        and recent_low <= ma20.iloc[last] * PULLBACK_MA20_HIGH
    )
    touch_ma30 = (
        recent_low >= ma30.iloc[last] * PULLBACK_MA30_LOW
        and recent_low <= ma30.iloc[last] * PULLBACK_MA30_HIGH
    )
    if not (touch_ma20 or touch_ma30):
        return False, {}

    # 5. 企稳：收盘价站在5日线上方，且当日收涨
    stabilize = (
        c.iloc[last] > ma5.iloc[last]
        and c.iloc[last] > c.iloc[last-1]
    )
    if not stabilize:
        return False, {}

    # 6. 乖离率控制：离MA20不远，避免追高
    if bias_ma20.iloc[last] <= 0 or bias_ma20.iloc[last] > BIAS_MA20_MAX:
        return False, {}

    # 7. KDJ条件：中位区间，K>D，J向上
    kdj_ok = (
        k.iloc[last] > KDJ_K_MIN
        and k.iloc[last] < KDJ_K_MAX
        and k.iloc[last] > d.iloc[last]
        and j.iloc[last] > j.iloc[last-1]
    )
    if not kdj_ok:
        return False, {}

    # 8. 量能条件：温和放量，不爆量不缩量
    vol_ok = (
        vol_ma5.iloc[last] > vol_ma20.iloc[last]
        and v.iloc[last] < vol_ma20.iloc[last] * VOL_MAX_RATIO
        and v.iloc[last] > vol_ma5.iloc[last] * VOL_MIN_RATIO
    )
    if not vol_ok:
        return False, {}

    # 9. 闪崩过滤
    daily_change = c / c.shift(1)
    min_change = daily_change.tail(FLASH_CRASH_DAYS).min()
    if min_change < FLASH_CRASH_LIMIT:
        return False, {}

    # 汇总详情
    detail = {
        "收盘价": round(c.iloc[last], 2),
        "MA5": round(ma5.iloc[last], 2),
        "MA10": round(ma10.iloc[last], 2),
        "MA20": round(ma20.iloc[last], 2),
        "MA30": round(ma30.iloc[last], 2),
        "MA60": round(ma60.iloc[last], 2),
        "KDJ_K": round(k.iloc[last], 2),
        "KDJ_D": round(d.iloc[last], 2),
        "KDJ_J": round(j.iloc[last], 2),
        "MA20乖离率(%)": round(bias_ma20.iloc[last] * 100, 2),
        "5日均量": round(vol_ma5.iloc[last], 0),
        "20日均量": round(vol_ma20.iloc[last], 0)
    }
    return True, detail


# ===================== 数据获取 =====================
def get_stock_pool():
    """获取A股股票池，预过滤ST、非主板标的"""
    lg = bs.login()
    if lg.error_code != "0":
        raise RuntimeError(f"baostock登录失败: {lg.error_msg}")

    # 获取当天所有股票
    rs = bs.query_all_stock(day=datetime.now().strftime("%Y-%m-%d"))
    if rs.error_code != "0":
        # 如果当天非交易日，取最近一个交易日
        date = datetime.now()
        for _ in range(10):
            date -= timedelta(days=1)
            rs = bs.query_all_stock(day=date.strftime("%Y-%m-%d"))
            if rs.error_code == "0":
                break

    stock_list = []
    while rs.next():
        row = rs.get_row_data()
        code = row[0]       # 格式：sh.600000 / sz.000001
        name = row[1]
        status = row[2]     # 1=上市，0=退市

        # 过滤退市
        if status != "1":
            continue

        # 过滤ST
        if FILTER_ST and ("ST" in name.upper() or "退" in name):
            continue

        # 过滤非主板
        code_num = code.split(".")[1]
        if MAIN_BOARD_ONLY:
            if not code_num.startswith(("600", "601", "603", "605", "000", "001", "002", "003")):
                continue

        stock_list.append({"code": code, "name": name, "code_num": code_num})

    bs.logout()
    print(f"股票池构建完成，共 {len(stock_list)} 只主板标的")
    return stock_list


def get_daily_data(bs_code):
    """获取单只股票前复权日线数据"""
    end_date = datetime.now().strftime("%Y-%m-%d")
    start_date = (datetime.now() - timedelta(days=HISTORY_DAYS * 2)).strftime("%Y-%m-%d")

    rs = bs.query_history_k_data_plus(
        bs_code,
        "date,open,high,low,close,volume",
        start_date=start_date,
        end_date=end_date,
        frequency="d",
        adjustflag="2"  # 2=前复权
    )

    if rs.error_code != "0":
        return None

    data_list = []
    while rs.next():
        data_list.append(rs.get_row_data())

    if len(data_list) < 80:
        return None

    df = pd.DataFrame(data_list, columns=["date", "open", "high", "low", "close", "volume"])
    df[["open", "high", "low", "close", "volume"]] = df[["open", "high", "low", "close", "volume"]].astype(float)
    df["date"] = pd.to_datetime(df["date"])
    return df.reset_index(drop=True)


# ===================== 主选股流程 =====================
def main():
    start_time = time.time()
    print("=" * 60)
    print("小韩MA均线回踩选股策略 启动")
    print("=" * 60)

    # 1. 获取股票池
    stock_pool = get_stock_pool()
    if not stock_pool:
        print("股票池为空，退出")
        return

    # 2. 登录baostock数据接口
    lg = bs.login()
    if lg.error_code != "0":
        print(f"登录失败: {lg.error_msg}")
        return

    result_list = []
    success_count = 0
    fail_count = 0

    print("\n开始筛选，每100只输出一次进度...")
    for idx, stock in enumerate(stock_pool):
        try:
            df = get_daily_data(stock["code"])
            if df is None:
                fail_count += 1
                continue

            is_signal, detail = check_signal(df)
            if is_signal:
                result_list.append({
                    "股票代码": stock["code_num"],
                    "股票名称": stock["name"],
                    "信号日期": df["date"].iloc[-1].strftime("%Y-%m-%d"),
                    **detail
                })

            success_count += 1

            # 进度输出
            if (idx + 1) % 100 == 0:
                elapsed = time.time() - start_time
                print(f"进度：{idx+1}/{len(stock_pool)} | 已发现信号：{len(result_list)} | 耗时：{elapsed:.1f}秒")

        except Exception as e:
            fail_count += 1
            continue

    bs.logout()

    # 3. 结果输出
    print("\n" + "=" * 60)
    print(f"筛选完成！总耗时：{time.time() - start_time:.1f}秒")
    print(f"成功处理：{success_count} 只 | 失败/跳过：{fail_count} 只")
    print(f"符合条件标的：{len(result_list)} 只")
    print("=" * 60)

    if result_list:
        result_df = pd.DataFrame(result_list)
        result_df.to_csv(OUTPUT_CSV, index=False, encoding="utf-8-sig")
        print(f"\n结果已保存至：{OUTPUT_CSV.resolve()}")
        print("\n符合条件标的列表：")
        print(result_df[["股票代码", "股票名称", "收盘价", "MA20乖离率(%)", "KDJ_K"]].to_string(index=False))
    else:
        print("当前没有符合条件的标的")


if __name__ == "__main__":
    main()
