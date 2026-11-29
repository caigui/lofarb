# -*- coding: utf-8 -*-
"""[AI-2026-11-24 重写] 底层穿透：季报持仓（ETF 层）× 当期合约敞口（DB）× 名义敞口倍数。

东哥 2026-11-24 定（原实现全部推翻）：
  1. 🔴 **不再用 yaml `penetration_rules`**。那是 2026-09-05 手写的静态快照
     （`期货占比` 0.4386 / 0.5161 之类），既没有报告期概念，又把「合同金额」当资产
     加进分母 —— `18.10 ÷ (17.21+18.10) = 43.86%` 正是这个错：敞口被自己稀释掉一半。
     真源改为 DB：`etf_contract_exposure`（ARM 唯一权威，由 roll + 官网核对维护）。
  2. 🔴 **分母 = 基金净值**，不是「合同金额 + 资产」。公式：
        某腿占基金净值% = 季报权重%(占净值) × 名义敞口倍数(futures_ratio) × 该腿在 ETF 内占比(inner_ratio)
     `futures_ratio` = 期货 + 互换的名义金额 ÷ 净资产（USO≈1.05，BNO/OILK/CRUD=1.0），
     `inner_ratio` = 腿内部比例（同组 in_book=1 的 inner 合计 = 1）。
  3. 🔴 **只有最新报告期做穿透**。合约腿是「当期快照」，与历史报告期无对应关系
     （原实现 `rules[sym]['期货合约']` 与 period 完全脱钩 ⇒ 切 TAB 只换权重不换合约，
     OILK 三行、USO 的 CL2610/CL2611 就是这么来的）。历史期只展示 ETF 层 + 标注「不穿透」。
"""
from __future__ import annotations

import os
import sqlite3
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List, Optional

BACKEND_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(BACKEND_DIR)  # 兜底用：ArbDashboard 根

_MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
# 数字月 → CME 月份码
_LETTER = {1: "F", 2: "G", 3: "H", 4: "J", 5: "K", 6: "M",
           7: "N", 8: "Q", 9: "U", 10: "V", 11: "X", 12: "Z"}


def _get_db_path() -> str:
    try:
        from arbcore.database.db_manager import _resolve_db_path
        return _resolve_db_path()
    except Exception:
        return os.path.join(PROJECT_ROOT, "database", "arb_master.db")


def _conn() -> sqlite3.Connection:
    c = sqlite3.connect(_get_db_path(), timeout=15)
    c.row_factory = sqlite3.Row
    return c


# --------------------------------------------------------------------------
# 读库
# --------------------------------------------------------------------------
def list_periods(fund_code: str) -> List[str]:
    """该基金有季报持仓的报告期（降序）。"""
    with _conn() as c:
        return [r[0] for r in c.execute(
            "SELECT DISTINCT report_period FROM fund_report_holdings "
            "WHERE fund_code=? ORDER BY report_period DESC", (fund_code,))]


def get_fund_holdings(fund_code: str, period: str) -> List[Dict[str, Any]]:
    """季报持仓（ETF 层）。weight 是占基金净值的小数（0.1923 = 19.23%）。"""
    with _conn() as c:
        return [dict(r) for r in c.execute(
            "SELECT symbol, name, weight, type, region, currency, report_date "
            "FROM fund_report_holdings WHERE fund_code=? AND report_period=? "
            "ORDER BY weight DESC", (fund_code, period))]


def get_exposure(fund_code: str) -> List[Dict[str, Any]]:
    """当期合约腿（`in_book=1`）。真源 = DB，ARM 侧由换月 + 官网核对维护。"""
    with _conn() as c:
        return [dict(r) for r in c.execute(
            "SELECT etf, weight_pct, futures_ratio, structure, contract_month, "
            "inner_ratio, variety, mcl_ok, as_of, source "
            "FROM etf_contract_exposure WHERE fund_code=? AND in_book=1 "
            "ORDER BY etf, contract_month", (fund_code,))]


def list_penetration_funds() -> List[Dict[str, Any]]:
    """有季报持仓的基金（替代原 yaml `penetration_rules` 清单）。"""
    with _conn() as c:
        rows = list(c.execute(
            "SELECT h.fund_code, MAX(h.report_period), "
            "  (SELECT fund_name FROM unified_fund_list u WHERE u.fund_code=h.fund_code) "
            "FROM fund_report_holdings h GROUP BY h.fund_code ORDER BY h.fund_code"))
    return [{"fund_code": r[0], "latest_period": r[1], "name": r[2] or r[0]} for r in rows]


# --------------------------------------------------------------------------
# 合约年月
# --------------------------------------------------------------------------
def _ym(code: str) -> tuple[str, str, str]:
    """'2701' → ('2027-01', 'Jan', 'F')；非 4 位数字（待实测/曲线分散）原样返回。"""
    s = (code or "").strip()
    if len(s) == 4 and s.isdigit():
        yy, mm = s[:2], int(s[2:])
        if 1 <= mm <= 12:
            return f"20{yy}-{mm:02d}", _MON[mm - 1], _LETTER[mm]
    return s, "", ""


def _display(code: str, variety: str) -> str:
    """'2701' + WTI → 'CLF7'；'2703' + Brent → 'COH7'。

    规则 = 品种前缀 + 月份码(1..12 → F..Z) + **年份末位 1 位**。
    依据（都是官方原文，不是自己编的）：
      · 03175 三星官网 Holdings：CLF7 / CLG7 / CLH7 / CLJ7
      · OILK ProShares 官网 Holdings：CLG7 / CLM7 / CLZ7
      · BCOM 官方日程表（BRNT/BRNG）：Jan27(COF7) → Mar27(COH7)
    🔴 2026-11-24 版曾写成 f"CL{yy}{letter}"（yy='27'）⇒ 输出 `CL27F` 这种四不像；
       正确是 `CLF7`。月份码在前、年份位在后，别倒置。
    """
    ym, _, letter = _ym(code)
    if not letter:
        return code or "—"
    year_digit = ym[3]  # '2027-01'[3] = '7'
    return f"{'CO' if variety == 'Brent' else 'CL'}{letter}{year_digit}"


# --------------------------------------------------------------------------
# 主计算
# --------------------------------------------------------------------------
def calculate_penetration(fund_code: str, period: Optional[str] = None) -> Dict[str, Any]:
    periods = list_periods(fund_code)
    if not periods:
        return {"error": f"未找到 {fund_code} 的季报持仓数据"}
    latest = periods[0]
    period = period or latest

    holdings = get_fund_holdings(fund_code, period)
    if not holdings:
        return {"error": f"未找到 {fund_code} {period} 的持仓数据"}

    etf_cover = sum(float(h["weight"] or 0) for h in holdings) * 100
    base: Dict[str, Any] = {
        "fund_code": fund_code,
        "period": period,
        "periods": periods,
        "is_latest": period == latest,
        "latest_period": latest,
        "report_date": holdings[0].get("report_date"),
        "holdings": [{"symbol": h["symbol"], "name": h["name"], "type": h["type"],
                      "region": h["region"],
                      "weight_pct": round(float(h["weight"] or 0) * 100, 2)} for h in holdings],
        "summary": {"etf_coverage_pct": round(etf_cover, 2)},
    }

    # 历史期：只给 ETF 层，不穿透（合约腿是当期快照，与历史报告期无对应关系）
    if period != latest:
        base["penetrated"] = []
        base["etf_rules"] = []
        base["warnings"] = [
            f"{period} 是历史报告期：合约腿只有「当期快照」，历史期不做穿透、只列 ETF 层。",
            f"要看合约请切到最新期 {latest}。",
        ]
        base["summary"].update({"total_penetrated_pct": None, "by_variety": {}, "by_month": {}})
        base["metadata"] = {
            "calc_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "data_source": "fund_report_holdings（历史期不穿透）",
        }
        return base

    exposure = get_exposure(fund_code)
    by_etf: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for e in exposure:
        by_etf[(e["etf"] or "").strip().upper()].append(e)

    legs: List[Dict[str, Any]] = []
    warnings: List[str] = []
    for h in holdings:
        sym = (h["symbol"] or "").strip().upper()
        w_pct = float(h["weight"] or 0) * 100
        rows = by_etf.get(sym)
        if not rows:
            warnings.append(f"{h['symbol']}（{w_pct:.2f}%）在 etf_contract_exposure 里没有当期腿 ⇒ 未穿透")
            continue
        for r in rows:
            ratio = float(r["futures_ratio"] or 0)
            inner = float(r["inner_ratio"] or 0)
            ym, label, _letter = _ym(r["contract_month"])
            code = _display(r["contract_month"], r["variety"])
            legs.append({
                "product": h["symbol"],
                "etf_weight_pct": round(w_pct, 2),       # 季报权重（占基金净值）
                "futures_ratio": round(ratio, 4),         # 名义敞口倍数 = 期货+互换÷净资产
                "contract_month": r["contract_month"],
                "contract_ym": ym,
                "month_label": label,
                "display_code": code,
                "inner_ratio": round(inner, 4),
                "final_pct": round(w_pct * ratio * inner, 4),
                "variety": r["variety"] or "",
                "mcl_ok": int(r["mcl_ok"] or 0),
                "as_of": r["as_of"],
                "structure": r["structure"] or "",
                "source": r["source"] or "",
                # 兼容字段（老 dist 仍可能读这三列/两条 summary，换前端后可删）
                "quarter_weight": round(w_pct, 2),
                "normalized_weight": round(w_pct, 2),
                "etf_ratio": round(ratio, 4),
                "contract_code": code,
                "contract_name": f"{r['variety'] or ''} {ym}".strip(),
            })
        if not any(_ym(x["contract_month"])[1] for x in rows):
            warnings.append(f"{h['symbol']} 的合约月未实测（{', '.join(x['contract_month'] for x in rows)}）"
                            f" ⇒ 该腿无双报告期归属，只计入品种合计")

    legs.sort(key=lambda x: (x["contract_ym"] == "", x["contract_ym"], x["variety"], -x["final_pct"]))

    by_variety: Dict[str, float] = defaultdict(float)
    by_month: Dict[str, Dict[str, Any]] = {}
    for x in legs:
        by_variety[x["variety"]] += x["final_pct"]
        if not x["contract_ym"]:
            continue
        m = by_month.setdefault(x["contract_ym"], {"ym": x["contract_ym"], "wti": 0.0, "brent": 0.0,
                                                   "cl": "", "brent_code": ""})
        if x["variety"] == "Brent":
            m["brent"] += x["final_pct"]
            # Brent 码由后端给（CO 前缀 + BCOM 口径），别让前端 replace('CL','B') 拼出 BG7 这种假代码
            if not m["brent_code"]:
                m["brent_code"] = x["display_code"]
        else:
            m["wti"] += x["final_pct"]
            # cl 只填该月真实存在的 WTI 腿代码；该月只有 Brent 腿时保持空
            # （旧写法 "CL" + display_code[2:] 遇到 Brent 会拼出 CLG7 这种假代码）
            if not m["cl"]:
                m["cl"] = x["display_code"]

    total = round(sum(x["final_pct"] for x in legs), 2)

    # 规则行（替代前端硬编码的 0.44 / 0.52）：按 ETF 汇总当期倍数与腿
    etf_rules = [{
        "etf": e["etf"],
        "futures_ratio": round(float(e["futures_ratio"] or 0), 4),
        "variety": e["variety"],
        "month": e["contract_month"],
        "display_code": _display(e["contract_month"], e["variety"]),
        "month_label": _ym(e["contract_month"])[1],
        "structure": e["structure"] or "",
    } for e in sorted(exposure, key=lambda r: (-float(r["weight_pct"] or 0), r["etf"]))]

    base.update({
        "penetrated": legs,
        "warnings": warnings,
        "etf_rules": etf_rules,
        "summary": {
            "etf_coverage_pct": round(etf_cover, 2),
            "total_penetrated_pct": total,
            "non_penetrable_pct": round(100 - total, 2),
            # 兼容老 dist 的字段名（换前端后可删）
            "total_quarter": round(etf_cover, 2),
            "total_penetrated": total,
            "by_variety": {k: round(v, 2) for k, v in by_variety.items()},
            "by_month": {k: {"ym": v["ym"], "wti": round(v["wti"], 2),
                             "brent": round(v["brent"], 2), "cl": v["cl"]}
                         for k, v in sorted(by_month.items())},
        },
        "metadata": {
            "calc_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "data_source": "季报权重=fund_report_holdings；合约腿+倍数=etf_contract_exposure(in_book=1)",
            "formula": "final% = 季报权重%(占净值) × futures_ratio × inner_ratio",
            "as_of": max((x["as_of"] or "") for x in legs) if legs else "",
        },
    })
    return base


if __name__ == "__main__":
    import json
    import sys

    _code = sys.argv[1] if len(sys.argv) > 1 else "160723"
    _per = sys.argv[2] if len(sys.argv) > 2 else None
    print(json.dumps(calculate_penetration(_code, _per), ensure_ascii=False, indent=2))
