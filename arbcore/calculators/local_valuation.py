# -*- coding: utf-8 -*-
"""local_valuation.py — 「本地估值 / 本地溢价」计算层（2026-12-22 灰度）

与 Woody 老链路完全隔离的**只读**计算：
  权重来自独立表 local_basket_weights（由 LocalFactorProvider 维护），
  基准价 / 汇率 / 净值来自本地库已有真值，实时价复用主看板已预取的 quotes_dict，
  最后调用统一的 basket_valuation() 核心（与老 rt_val 同一公式，只是喂进去的篮子来源不同）。

铁律：
  - 不伪装：任一组件缺实时活价 / 缺基准价 / 缺汇率 → 直接返回 None（前端显 '-'），
    绝不拿基准价、陈旧采样值或中间价顶替；
  - 不使用 hedge / calibration：本地链路一律走矩阵公式（hedge 是 Woody 的常量折叠优化）；
  - 不写库、不发起网络请求，纯计算，便于逐列核对与单测。
"""

import logging
from typing import Any, Dict, List, Optional

from .unified_valuation import basket_valuation
from .valuation_data_engine import resolve_base_symbol

logger = logging.getLogger(__name__)


def resolve_fx_now(code: str, category: str, daily_snapshot: Dict[str, Any],
                   eur_codes=(), spot_codes=()) -> Optional[float]:
    """与 fund_service 老实时估值分支（:3130-3160）同源的「当前汇率」口径。

    eur_codes / spot_codes 由调用方传入 fund_service 的模块级常量，避免本模块反向依赖服务层。
    """
    if code in eur_codes:
        fx = daily_snapshot.get('eur_cny_mid')
    elif category == 'QDII日本':
        fx = daily_snapshot.get('jpy_cny_mid')
    elif category == 'QDII亚洲':
        fx = daily_snapshot.get('hkd_cny_mid')
    else:
        fx = daily_snapshot.get('usd_cny_mid')
    if code in spot_codes:
        spot_col = ('eur_cny_spot' if code in eur_codes
                    else 'hkd_cny_mid' if category == 'QDII亚洲'
                    else 'usd_cny_spot')
        spot = daily_snapshot.get(spot_col) or 0
        fx = spot if spot > 0 else 0  # 在岸价不可用 → 禁止用中间价兜底
    try:
        return float(fx) if fx and float(fx) > 0 else None
    except (TypeError, ValueError):
        return None


def fx_column(code: str, category: str, eur_codes=()) -> str:
    """与 dynamic_valuation.get_base_data 同源的基准日汇率列。"""
    if code in eur_codes:
        return 'eur_cny_mid'
    if category == 'QDII日本':
        return 'jpy_cny_mid'
    if category == 'QDII亚洲':
        return 'hkd_cny_mid'
    return 'usd_cny_mid'


def _quote_price(q: Any) -> float:
    """从 quotes_dict 的行情 dict 中取『买一价优先』（与老 basket 分支一致）。"""
    if not isinstance(q, dict):
        try:
            return float(q) if q else 0.0
        except (TypeError, ValueError):
            return 0.0
    bid = q.get('bid')
    if isinstance(bid, (list, tuple)):
        bid = bid[0] if bid else None
    try:
        b = float(bid) if bid else 0.0
    except (TypeError, ValueError):
        b = 0.0
    if b > 0:
        return b
    try:
        p = float(q.get('price') or 0)
    except (TypeError, ValueError):
        p = 0.0
    return p


def _resolve_base_day(conn, code: str, nav_date: str, col: str,
                      weight_rows: List[Dict[str, Any]], max_lookback: int = 5):
    """基准日回溯：找最近一个「同时有官方净值 + 该币种汇率 + 全部组件基准价」的交易日。

    与 dynamic_valuation.get_base_data 的「向前回溯最近有效日期」同源，但判据更严（要求全部
    组件都有价），且**明确标注回溯**，绝不静默用旧值顶替今日。最多回溯 max_lookback 个有净值日。
    返回 (base_date, base_nav, fx_base) 或 None。
    """
    sym_pairs = []
    for w in weight_rows:
        full = str(w.get('symbol') or '').strip()
        if full and float(w.get('weight') or 0) != 0:
            sym_pairs.append((full, resolve_base_symbol(full)))
    if not sym_pairs:
        return None
    candidates = conn.execute(
        "SELECT date, nav FROM unified_fund_history "
        "WHERE fund_code=? AND nav>0 AND date<=? ORDER BY date DESC LIMIT ?",
        (code, nav_date, max_lookback),
    ).fetchall()
    for d, nav in candidates:
        d = str(d)[:10]
        row = conn.execute(f"SELECT {col} FROM exchange_rate WHERE date=?", (d,)).fetchone()
        fx_base = float(row[0]) if row and row[0] else None
        if not fx_base or fx_base <= 0:
            continue
        ok = True
        for full, base in sym_pairs:
            hit = conn.execute(
                "SELECT 1 FROM usa_etf_daily_prices WHERE date=? AND symbol IN (?,?) AND price>0 LIMIT 1",
                (d, full, base),
            ).fetchone()
            if not hit:
                ok = False
                break
        if ok:
            return d, float(nav), fx_base
    return None


def compute_local_valuation(
    conn,
    code: str,
    *,
    nav: float,
    nav_date: str,
    position: float,
    category: str,
    quotes_dict: Dict[str, Any],
    fx_now: Optional[float],
    weight_rows: List[Dict[str, Any]],
    lof_ask1: Optional[float] = None,
    eur_codes=(),
) -> Dict[str, Any]:
    """计算本地估值与本地溢价。

    返回 {'local_val','local_premium','reason','base_date','components'}；
    local_val 为 None 时 local_premium 恒 None，reason 说明原因（供日志/前端 title）。
    """
    out = {'local_val': None, 'local_premium': None, 'reason': '',
           'base_date': nav_date, 'components': []}
    if not weight_rows:
        out['reason'] = '无本地权重（未纳入首批或未执行 sync_local_basket_weights.py --apply）'
        return out
    try:
        base_nav = float(nav or 0)
        pos = float(position) if position is not None else None
    except (TypeError, ValueError):
        out['reason'] = '净值/仓位非数值'
        return out
    if base_nav <= 0:
        out['reason'] = '无有效官方净值'
        return out
    if pos is None or pos <= 0:
        out['reason'] = '无有效仓位'
        return out
    base_date = str(nav_date or '')[:10]
    if not base_date:
        out['reason'] = '无净值日期（无法确定基准日）'
        return out
    if fx_now is None or fx_now <= 0:
        out['reason'] = '当前汇率不可用'
        return out

    col = fx_column(code, category, eur_codes)
    # 基准日需同时具备「官方净值 + 该币种汇率 + 全部组件基准价」；不满足则按老逻辑
    # 同源规则回溯最近有效交易日，并在 base_date / reason 中明确标注（不静默伪装）。
    resolved = _resolve_base_day(conn, code, base_date, col, weight_rows)
    if not resolved:
        out['reason'] = f'基准日 {base_date} 起近 5 个净值日无完整净值/汇率/组件基准价'
        return out
    base_date, base_nav, fx_base = resolved
    out['base_date'] = base_date

    components: List[Dict[str, Any]] = []
    missing: List[str] = []
    for w in weight_rows:
        full_sym = str(w.get('symbol') or '').strip()
        weight = float(w.get('weight') or 0) / 100.0
        if not full_sym or weight == 0:
            continue
        base_sym = resolve_base_symbol(full_sym)
        # 基准价：按完整 symbol 优先，再退化到基础代码（与 assemble_dynamic_components 同顺序）。
        # 取 price 列（市场价）——本地链路走矩阵公式，需要真实价格变化率。
        b_price = 0.0
        for sym in (full_sym, base_sym):
            row = conn.execute(
                "SELECT price FROM usa_etf_daily_prices WHERE date=? AND symbol=? AND price>0",
                (base_date, sym),
            ).fetchone()
            if row and row[0]:
                b_price = float(row[0])
                break
        if b_price <= 0:
            missing.append(f'{full_sym}(无基准价@{base_date})')
            continue
        # 实时价：只认 quotes_dict 里的活价，绝不退化到基准价（铁律「不伪装」）。
        c_price = _quote_price(quotes_dict.get(base_sym)) or _quote_price(quotes_dict.get(full_sym))
        if c_price <= 0:
            missing.append(f'{full_sym}(无实时活价)')
            continue
        components.append({'symbol': full_sym, 'current_price': c_price,
                           'base_price': b_price, 'weight': weight})
    out['components'] = components
    if missing:
        out['reason'] = '组件缺价: ' + ', '.join(missing)
        return out
    if not components:
        out['reason'] = '无有效组件'
        return out

    val = basket_valuation(base_nav, pos, components, fx_base, fx_now, hedge=None)
    if val is None or val <= 0:
        out['reason'] = '估值核心返回空（检查仓位/汇率/组件）'
        return out
    out['local_val'] = round(val, 4)
    # 与老 rt_premium 后端口径一致（LOF卖一 / rt_val - 1，百分数）
    try:
        ask = float(lof_ask1) if lof_ask1 else 0.0
    except (TypeError, ValueError):
        ask = 0.0
    if ask > 0:
        out['local_premium'] = round((ask / val - 1) * 100, 3)
    out['reason'] = 'ok' if base_date == str(nav_date)[:10] else f'ok(基准回溯至 {base_date})'
    return out
