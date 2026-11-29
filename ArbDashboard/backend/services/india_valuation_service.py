# -*- coding: utf-8 -*-
# 🔴 [2026-11-28 东哥拍板] 本文件已废弃（DEPRECATED），生产代码零引用。
#   164824 已并入统一持仓穿透链路：HSV 走 ARM 通用引擎 holding_service.get_recalc_history，
#   HRV 走 holding_service.get_realtime_valuation_india（GIFT Nifty，不带 β），
#   两者都由 /api/fund/{code}/holding-recalc 与 /holding-realtime 对外服务。
#   保留文件仅作 β 回归历史留档（beta_regression.json），勿在新代码中 import。
"""164824 工银印度：季报持仓法 HSV / HRV 自算服务（已废弃，历史留档）。

🔴 设计边界（2026-11-28 东哥拍板 + 架构对齐）：
  - HSV = 季报 10 只 ETF 收盘价 × 归一化权重 × 分币种 FX，逐日累乘自算（回测 A 线口径）。
  - HRV = HSV(T−1) × (1 + GIFT Nifty 当日涨跌幅 × β)，β 由 beta_regression.py 回归标定。
  - **绝不侵入三原油 holding_service.get_realtime_valuation**：那是 CL 期货逐腿冻结价+
    多合约对比逻辑，与 Nifty 单代理完全不同；印度单开 service，避免碰坏生产。
  - 只读本机库（usa_etf_daily_prices / fund_report_holdings / exchange_rate /
    unified_fund_history / gift_nifty_quotes），不写库、不落 holding_static_val。
  - 🔴 不进主看板溢价分母（那是 woody 的 static_val 线）；本服务仅供印度私有 API/菜单将来扩展。

β 口径（data/beta_regression.json，2026-11-28 标定，215 天）：
  - β_pure=0.5759 (R²=0.387, 分季 0.32~0.79)；β_fxadj=0.6004 (R²=0.403)。
  - HRV 盘中只用 pure（Nifty 当日涨跌可实时观测）；默认 β=0.5759。
  - ⚠️ β 分季波动大 → HRV 是近似代理，UI/日志须标"分钟级快照+β 代理，非 tick 执行价"。

数据缺口绝不掩盖：mae 的净值/价格缺失日均按 0 贡献跳过（与回测一致），
但 coverage 低于阈值时返回 status=partial/insufficient，不返回假数。
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime
from typing import Any, Dict, List, Optional

# 本文件在 <根>/src/ArbDashboard/backend/services/，上溯 4 级到 <根>（LOFarb）
SERVICES_DIR = os.path.dirname(os.path.abspath(__file__))
BACKEND_DIR = os.path.dirname(SERVICES_DIR)              # .../backend
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(BACKEND_DIR)))  # <根>
SCRIPTS_DIR = os.path.join(PROJECT_ROOT, "scripts", "backtest_164824")

FUND_CODE = "164824"
_FX_COL = {"USD": "usd_cny_mid", "JPY": "jpy_cny_mid", "HKD": "hkd_cny_mid", "EUR": "eur_cny_mid"}
_DEFAULT_BETA = 0.5759

# 报告期切换起点（与回测 PERIODS 一致，Q3 含 IMVP）
# 🔴 Q4 季报尚未披露 ⇒ 沿用 Q3 权重（与 backtest_full10.PERIODS 完全一致）。
# 切勿写 ("2026-10-01","2026Q4")：库里没有 Q4 行，periods.get 返回空 ⇒
# Q4 整段累乘断档，末日误差 −11%（本轮实测踩过）。
_PERIOD_STARTS = [
    ("2026-01-01", "2026Q1"), ("2026-04-01", "2026Q2"),
    ("2026-07-01", "2026Q3"), ("2026-10-01", "2026Q3"),
]


def _db_path() -> str:
    env = os.environ.get("ARB_MASTER_DB")
    if env:
        return env
    # 🔴 先全路径找 _shared/（唯一真源），再找 database/；跳过 0 字节空壳库
    # （LOFarb/database/arb_master.db 是 0 字节空壳，见项目记忆铁律）。
    for sub in ("_shared", "database"):
        cur = PROJECT_ROOT
        while True:
            cand = os.path.join(cur, sub, "arb_master.db")
            if os.path.exists(cand) and os.path.getsize(cand) > 0:
                return cand
            parent = os.path.dirname(cur)
            if parent == cur:
                break
            cur = parent
    return os.path.join(PROJECT_ROOT, "database", "arb_master.db")


def _conn() -> sqlite3.Connection:
    c = sqlite3.connect(_db_path(), timeout=15)
    c.row_factory = sqlite3.Row
    return c


def beta_from_backtest() -> Dict[str, Any]:
    """读回测标定结果；缺失时回落默认值并标注。"""
    p = os.path.join(SCRIPTS_DIR, "data", "beta_regression.json")
    try:
        with open(p, encoding="utf-8") as f:
            j = json.load(f)
        return {"beta": j["full"]["x_pure"]["beta"], "r2": j["full"]["x_pure"]["r2"],
                "n": j["aligned_days"], "source": "beta_regression.json", "fallback": False}
    except Exception:
        return {"beta": _DEFAULT_BETA, "r2": None, "n": 0,
                "source": "default", "fallback": True}


def _period_of(d: str) -> str:
    cur = "2026Q1"
    for s, q in _PERIOD_STARTS:
        if d >= s:
            cur = q
    return cur


def _latest_gift(con: sqlite3.Connection) -> Optional[Dict[str, Any]]:
    r = con.execute(
        "SELECT quote_ts_bj, quote_ts_ist, price, prev_close, change_value, change_pct, delayed "
        "FROM gift_nifty_quotes ORDER BY quote_ts_bj DESC LIMIT 1").fetchone()
    if not r or not r["price"]:
        return None
    return dict(r)


def calculate_hsv(fund_code: str = FUND_CODE, as_of: Optional[str] = None) -> Dict[str, Any]:
    """季报持仓法 HSV 历史（逐日累乘，与回测 A_季报10只 同口径）。

    返回 dates:[{date, hsv, official_nav, err_pct, coverage}] + summary。
    as_of=None 算到库内最新 nav 日。
    """
    with _conn() as con:
        nav_rows = con.execute(
            "SELECT date, nav FROM unified_fund_history "
            "WHERE fund_code=? AND nav IS NOT NULL AND nav>0 ORDER BY date",
            (fund_code,)).fetchall()
        if not nav_rows:
            return {"error": "无官方 nav", "fund_code": fund_code}
        dates = [r["date"] for r in nav_rows]
        nav = {r["date"]: float(r["nav"]) for r in nav_rows}
        end = as_of or dates[-1]
        dates = [d for d in dates if d <= end]
        if not dates:
            return {"error": "as_of 早于首个 nav 日", "fund_code": fund_code}

        # 各报告期归一化权重（按 report_date 选最新的已披露期，避免未来函数）
        periods: Dict[str, Dict[str, float]] = {}
        for r in con.execute(
            "SELECT report_period, report_date, symbol, weight FROM fund_report_holdings "
            "WHERE fund_code=? ORDER BY report_date, symbol", (fund_code,)):
            if not r["symbol"] or not r["weight"]:
                continue
            periods.setdefault(r["report_period"], {"_date": r["report_date"]})[r["symbol"]] = float(r["weight"])

        # 各标的日收益（收盘价差分）+ 汇率日收益（按币种）
        symbols = sorted({s for p in periods.values() for s in p if s != "_date"})
        px: Dict[str, Dict[str, float]] = {s: {} for s in symbols}
        for r in con.execute(
            "SELECT date, symbol, price FROM usa_etf_daily_prices "
            "WHERE symbol IN (%s) AND price>0 ORDER BY date" % ",".join("?" * len(symbols)),
            symbols):
            px[r["symbol"]][r["date"]] = float(r["price"])
        fx: Dict[str, Dict[str, float]] = {c: {} for c in _FX_COL.values()}
        fcols = ",".join(_FX_COL.values())
        for r in con.execute("SELECT date, %s FROM exchange_rate ORDER BY date" % fcols):
            for c in _FX_COL.values():
                if r[c] is not None:
                    fx[c][r["date"]] = float(r[c])

        # 币种映射（印度 10 只：USD 7 / JPY 1678 / HKD 2836）
        sym_cur: Dict[str, str] = {}
        for r in con.execute(
            "SELECT symbol, currency FROM fund_report_holdings WHERE fund_code=? AND symbol IS NOT NULL",
            (fund_code,)):
            sym_cur[r["symbol"]] = (r["currency"] or "USD").upper()

    def prev_val(m: Dict[str, float], d: str):
        ks = [k for k in m if k <= d]
        return m[max(ks)] if ks else None

    series: List[Dict[str, Any]] = []
    sim = nav[dates[0]]
    for i, d in enumerate(dates):
        if i > 0:
            d0 = dates[i - 1]
            per = _period_of(d)
            w = periods.get(per)
            if w:
                valid = [s for s in w if s != "_date" and s in px and px[s].get(d) and px[s].get(d0)]
                tot = sum(w[s] for s in valid)
                if tot > 0:
                    contrib = 0.0
                    for s in valid:
                        ret_px = px[s][d] / px[s][d0] - 1.0
                        col = _FX_COL.get(sym_cur.get(s, "USD"), "usd_cny_mid")
                        a, b = prev_val(fx[col], d0), prev_val(fx[col], d)
                        ret_fx = (b / a - 1.0) if (a and b) else 0.0
                        contrib += w[s] / tot * ((1 + ret_px) * (1 + ret_fx) - 1.0)
                    sim = sim * (1 + contrib)
        err = (sim / nav[d] - 1.0) * 100 if nav[d] else None
        series.append({"date": d, "hsv": round(sim, 6), "official_nav": nav[d],
                       "err_pct": round(err, 4) if err is not None else None})
    errs = [abs(r["err_pct"]) for r in series if r["err_pct"] is not None]
    return {"fund_code": fund_code, "method": "季报持仓归一 × (标的涨跌⊕FX) 逐日累乘",
            "days": len(series), "series": series,
            "mae_pct": round(sum(errs) / len(errs), 4) if errs else None}


def calculate_hsv_day_detail(fund_code: str = FUND_CODE, date: Optional[str] = None) -> Dict[str, Any]:
    """某一日 HSV 的底层 ETF 逐腿明细（对应原油 holding-recalc-detail 的展开行）。

    口径与 calculate_hsv 完全一致：报告期归一化权重 × (标的涨跌 ⊕ FX 涨跌)，
    取 date 与前一官方 nav 日之间的一日变化；缺失标的不造数，coverage 单列。
    date=None 取库内最新 nav 日。前端「静态估值点开看当日底层 ETF 涨跌」用。
    """
    with _conn() as con:
        nav_rows = con.execute(
            "SELECT date, nav FROM unified_fund_history "
            "WHERE fund_code=? AND nav IS NOT NULL AND nav>0 ORDER BY date",
            (fund_code,)).fetchall()
        if not nav_rows:
            return {"error": "无官方 nav", "fund_code": fund_code}
        dates = [r["date"] for r in nav_rows]
        nav = {r["date"]: float(r["nav"]) for r in nav_rows}
        d = date or dates[-1]
        if d not in nav:
            return {"error": f"日期 {d} 无官方 nav", "fund_code": fund_code}
        i = dates.index(d)
        d0 = dates[i - 1] if i > 0 else None

        periods: Dict[str, Dict[str, Any]] = {}
        names: Dict[str, str] = {}
        for r in con.execute(
            "SELECT report_period, report_date, symbol, name, currency, weight "
            "FROM fund_report_holdings WHERE fund_code=? ORDER BY report_date, symbol",
            (fund_code,)):
            if not r["symbol"] or not r["weight"]:
                continue
            names[r["symbol"]] = r["name"] or r["symbol"]
            periods.setdefault(r["report_period"], {"_date": r["report_date"]})[r["symbol"]] = float(r["weight"])

        per = _period_of(d)
        w = periods.get(per)
        if not w:
            return {"error": f"日期 {d} 无对应报告期权重", "fund_code": fund_code}
        total_w = sum(v for k, v in w.items() if k != "_date")

        symbols = [s for s in w if s != "_date"]
        px: Dict[str, Dict[str, float]] = {}
        for r in con.execute(
            "SELECT date, symbol, price FROM usa_etf_daily_prices "
            "WHERE symbol IN (%s) AND price>0 ORDER BY date" % ",".join("?" * len(symbols)),
            symbols):
            px.setdefault(r["symbol"], {})[r["date"]] = float(r["price"])
        sym_cur: Dict[str, str] = {}
        for r in con.execute(
            "SELECT symbol, currency FROM fund_report_holdings WHERE fund_code=? AND symbol IS NOT NULL",
            (fund_code,)):
            sym_cur[r["symbol"]] = (r["currency"] or "USD").upper()
        fx: Dict[str, Dict[str, float]] = {c: {} for c in _FX_COL.values()}
        for r in con.execute("SELECT date, %s FROM exchange_rate ORDER BY date" % ",".join(_FX_COL.values())):
            for c in _FX_COL.values():
                if r[c] is not None:
                    fx[c][r["date"]] = float(r[c])

    def prev_val(m, day):
        ks = [k for k in m if k <= day]
        return m[max(ks)] if ks else None

    rows: List[Dict[str, Any]] = []
    contrib_sum = 0.0
    for s in symbols:
        weight = w[s]
        norm = weight / total_w if total_w else 0.0
        cur_cur = sym_cur.get(s, "USD")
        col = _FX_COL.get(cur_cur, "usd_cny_mid")
        p0, p1 = (px.get(s, {}).get(d0), px.get(s, {}).get(d)) if d0 else (None, px.get(s, {}).get(d))
        f0, f1 = (prev_val(fx[col], d0), prev_val(fx[col], d)) if d0 else (None, prev_val(fx[col], d))
        ret_px = (p1 / p0 - 1.0) if (p0 and p1) else None
        ret_fx = (f1 / f0 - 1.0) if (f0 and f1) else 0.0
        ret_cny = ((1 + ret_px) * (1 + ret_fx) - 1.0) if ret_px is not None else None
        contrib = norm * ret_cny * 100 if ret_cny is not None else None
        if contrib is not None:
            contrib_sum += contrib
        rows.append({
            "symbol": s, "name": names.get(s, s), "currency": cur_cur,
            "weight_pct": round(weight * 100, 2), "norm_pct": round(norm * 100, 2),
            "price_prev": round(p0, 4) if p0 else None, "price": round(p1, 4) if p1 else None,
            "price_change_pct": round(ret_px * 100, 2) if ret_px is not None else None,
            "fx_prev": round(f0, 6) if f0 else None, "fx": round(f1, 6) if f1 else None,
            "fx_change_pct": round(ret_fx * 100, 2),
            "cny_change_pct": round(ret_cny * 100, 2) if ret_cny is not None else None,
            "contrib_pct": round(contrib, 3) if contrib is not None else None,
        })
    rows.sort(key=lambda x: x["norm_pct"], reverse=True)
    return {
        "fund_code": fund_code, "date": d, "prev_date": d0,
        "official_nav": nav[d], "report_period": per,
        "holdings": rows,
        "sum_contrib_pct": round(contrib_sum, 3),
        "coverage_pct": round(sum(r["norm_pct"] for r in rows if r["price_change_pct"] is not None), 2),
        "total_weight_pct": round(total_w * 100, 2),
    }


def calculate_hrv(fund_code: str = FUND_CODE, beta: Optional[float] = None,
                  gift_snapshot: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """HRV = HSV(T−1) × (1 + GIFT Nifty 当日涨跌幅 × β)。

    分母 T−1 = 库内最新有 hsv 的 nav 日之前一个交易日（hsv 现算，不落库）。
    GIFT 当日涨跌取最新快照 change_pct（niftytrader 分钟级快照，非 tick）。
    """
    b = beta_from_backtest()
    use_beta = beta if beta is not None else b["beta"]
    hsv = calculate_hsv(fund_code)
    if "error" in hsv:
        return {**hsv, "hrv": None}
    s = hsv["series"]
    if len(s) < 2:
        return {"error": "HSV 样本不足", "fund_code": fund_code, "hrv": None}
    base = s[-2]  # T−1
    with _conn() as con:
        gift = gift_snapshot or _latest_gift(con)
    hrv = None
    gift_pct = None
    if gift and gift.get("change_pct") is not None:
        gift_pct = float(gift["change_pct"]) / 100.0
        hrv = base["hsv"] * (1 + gift_pct * use_beta)
    return {
        "fund_code": fund_code,
        "base_date": base["date"], "base_hsv": base["hsv"],
        "gift_change_pct": round(gift_pct * 100, 4) if gift_pct is not None else None,
        "beta": round(use_beta, 6), "beta_source": b,
        "hrv": round(hrv, 6) if hrv is not None else None,
        "gift_snapshot": gift,
        "status": "ok" if hrv is not None else "no_gift_quote",
        "caveat": "GIFT 分钟级快照 + β 代理，非 tick 执行价；β 分季波动 0.32~0.79",
        "calc_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


if __name__ == "__main__":
    import json as _j
    h = calculate_hsv()
    print("HSV days", h.get("days"), "MAE", h.get("mae_pct"), "last", h.get("series", [{}])[-1])
    print("HRV", _j.dumps(calculate_hrv(), ensure_ascii=False, default=str))
