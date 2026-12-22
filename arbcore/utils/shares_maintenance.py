# -*- coding: utf-8 -*-
"""[2026-12-22] 场内份额「新增(shares_added)」维护工具（lofarb 侧新增）。

背景
----
主看板「份额 / 新增 / 换手率」三列来自 `unified_fund_history` 的
`shares / shares_added / turnover_rate`。此前 lofarb 侧只有 step9 写 `shares`，
`shares_added` 几乎恒 NULL；且 step9 失败的 12-21 份额全空。ETFarb 的
`ShareDirectFetcher.save_rows` 虽会求差，但它取的是「上一有记录行」（不判是否相邻
交易日），lofarb 侧也未调用。本模块提供与看板展示同一口径的维护函数：

口径
----
  shares_added(T) = shares(T) − shares(T 的上一 A 股交易日)
  · 上一交易日的份额缺失（未采到） ⇒ 留 NULL（宁缺毋假，不跨日硬减造假差值）
  · 相邻判定走 `arbcore.utils.market_calendar.are_adjacent_trading_days`
    （周末/法定长假都能正确判断，替代原「自然日差 ≤ 4」近似）

函数
----
  compute_shares_added(dates, shares)   纯函数：按日期升序的份额序列 → 新增序列
  recompute_shares_added(conn, ...)     按 DB 现有 shares 重算并落库 shares_added
  merge_nontrading_share_rows(conn)     非交易日孤儿份额行并入上一交易日（修 12-19 周六快照误标）
  repair_shares(conn)                   上面两步的总入口
"""
import logging
import math

from .market_calendar import (
    are_adjacent_trading_days,
    get_previous_trading_day,
    is_trading_day,
)

logger = logging.getLogger(__name__)


def _is_nan(v):
    return v is None or (isinstance(v, float) and math.isnan(v))


def compute_shares_added(dates, shares):
    """按日期升序的 (dates, shares) 序列 → shares_added 列表（等长）。

    仅当「上一个有份额的日期」正好是本日期的上一交易日时才给差值，否则 None。
    """
    out = []
    prev_date = None
    prev_sh = None
    for d, sh in zip(dates, shares):
        if _is_nan(sh):
            out.append(None)
            continue
        ds = str(d)[:10]
        val = None
        if prev_sh is not None and are_adjacent_trading_days(prev_date, ds):
            val = round(float(sh) - float(prev_sh), 4)
        out.append(val)
        prev_date = ds
        prev_sh = float(sh)
    return out


def _is_trading_date(d):
    """'YYYY-MM-DD' 是否 A 股交易日；日历异常时退回「非周末」判断。"""
    try:
        from datetime import date as _date
        return bool(is_trading_day('A_SHARE', _date.fromisoformat(str(d)[:10])))
    except Exception:
        try:
            from datetime import date as _date
            return _date.fromisoformat(str(d)[:10]).weekday() < 5
        except Exception:
            return True


def _lofarb_codes(conn):
    """lofarb 自己的标的清单（`unified_fund_list.fund_code`）。

    ⚠️ 本机 arb_master.db 与 etfarb **共用同一个库**（半合并状态），表里还有 511990/511880
    等 etfarb 标的（in_arbtest 区）。按用户「暂不合并两个项目」的要求，维护工具默认**只碰
    lofarb 清单内的基金**，绝不改 etfarb 写的行（其 shares_added 由 etfarb 自己维护）。
    """
    try:
        return {str(r[0]) for r in conn.execute(
            "SELECT fund_code FROM unified_fund_list").fetchall() if r[0]}
    except Exception:
        return None


def recompute_shares_added(conn, codes=None, since_date=None, dry_run=False):
    """按「相邻 A 股交易日」重算 `unified_fund_history.shares_added` 并落库。

    参数
      codes      : 只重算这些基金（默认 = lofarb 标的清单 unified_fund_list；显式传 'ALL' 才全库）。
      since_date : 只写回 >= 该日期的行（仍会读更早的份额做前值）；默认全量。
      dry_run    : 只统计不写库。
    返回 (scanned_rows, updated_rows)。
    """
    cur = conn.cursor()
    if codes is None:
        codes = _lofarb_codes(conn)
    elif isinstance(codes, str) and codes.upper() == 'ALL':
        codes = None
    sql = ("SELECT fund_code, date, shares, shares_added FROM unified_fund_history "
           "WHERE shares IS NOT NULL")
    params = []
    if codes:
        _codes = [str(c) for c in codes]
        sql += " AND fund_code IN (%s)" % ",".join("?" for _ in _codes)
        params = _codes
    sql += " ORDER BY fund_code, date"
    rows = cur.execute(sql, params).fetchall()

    updates = []
    prev = {}
    for code, d, sh, sa in rows:
        ds = str(d)[:10]
        new_val = None
        p = prev.get(code)
        if p is not None and are_adjacent_trading_days(p[0], ds):
            new_val = round(float(sh) - float(p[1]), 4)
        prev[code] = (ds, sh)
        if since_date and ds < since_date:
            continue
        old = None if _is_nan(sa) else round(float(sa), 4)
        if old is None and new_val is None:
            continue
        if old is not None and new_val is not None and abs(old - new_val) < 1e-6:
            continue
        updates.append((new_val, code, d))

    if updates and not dry_run:
        cur.executemany(
            "UPDATE unified_fund_history SET shares_added=? WHERE fund_code=? AND date=?",
            updates,
        )
        conn.commit()
    return len(rows), len(updates)


# 孤儿行判据：除份额/新增外，行情派生列全空（即「仅份额」行，非交易日不该存在）
_ORPHAN_COLS = ("price", "nav", "static_val", "trade_volume", "premium", "index_close")


def merge_nontrading_share_rows(conn, dry_run=False, codes=None):
    """把落在**非交易日**的「仅份额」孤儿行并入上一 A 股交易日行。

    来源：沪市 ETF(51/52/56/58) 份额取自腾讯实时快照，原实现总以 `today` 为日期 ——
    周末/节假日（及 12-19 周六补跑）写出 shares-only 孤儿行，占住主看板「最近份额」
    日期、堵住相邻交易日求差。现将其 shares/shares_added 并入上一交易日行后删除孤儿行。

    ⚠️ 默认只处理 lofarb 清单（unified_fund_list）内的基金；同库 etfarb 标的的孤儿行
    原样保留（不越界改别人数据）。

    返回统计 dict：{"dates": [...], "merged": n, "skipped": n}
    """
    cur = conn.cursor()
    if codes is None:
        codes = _lofarb_codes(conn)
    elif isinstance(codes, str) and codes.upper() == 'ALL':
        codes = None
    scope = set(str(c) for c in codes) if codes else None
    dates = [r[0] for r in cur.execute(
        "SELECT DISTINCT date FROM unified_fund_history WHERE shares IS NOT NULL ORDER BY date"
    ).fetchall()]
    nontd = [d for d in dates if not _is_trading_date(d)]
    merged = skipped = 0
    for d in nontd:
        ds = str(d)[:10]
        try:
            prev_td = get_previous_trading_day(_to_date(ds)).isoformat()
        except Exception:
            skipped += 1
            continue
        rows = cur.execute(
            "SELECT fund_code, shares, shares_added, %s FROM unified_fund_history "
            "WHERE date=? AND shares IS NOT NULL" % ",".join(_ORPHAN_COLS),
            (d,),
        ).fetchall()
        for r in rows:
            code, sh, sa = r[0], r[1], r[2]
            extra = r[3:]
            if scope is not None and str(code) not in scope:
                continue          # 非 lofarb 标的（同库 etfarb 行）→ 不碰
            if any(v is not None for v in extra):
                # 该行还带行情数据（异常形态），不动它，交人工确认
                skipped += 1
                continue
            tgt = cur.execute(
                "SELECT id, shares FROM unified_fund_history WHERE fund_code=? AND date=?",
                (code, prev_td),
            ).fetchone()
            if tgt is None:
                if not dry_run:
                    cur.execute(
                        "UPDATE unified_fund_history SET date=?, writer='lofarb:shares_repair' "
                        "WHERE fund_code=? AND date=?",
                        (prev_td, code, d),
                    )
                merged += 1
            elif tgt[1] is None:
                if not dry_run:
                    cur.execute(
                        "UPDATE unified_fund_history SET shares=?, shares_added=?, "
                        "writer='lofarb:shares_repair' WHERE id=?",
                        (sh, sa, tgt[0]),
                    )
                    cur.execute(
                        "DELETE FROM unified_fund_history WHERE fund_code=? AND date=?",
                        (code, d),
                    )
                merged += 1
            else:
                # 目标行已有份额：以目标为准，仅清掉孤儿行
                if not dry_run:
                    cur.execute(
                        "DELETE FROM unified_fund_history WHERE fund_code=? AND date=?",
                        (code, d),
                    )
                skipped += 1
    if not dry_run:
        conn.commit()
    return {"dates": nontd, "merged": merged, "skipped": skipped}


def _to_date(s):
    from datetime import date as _date
    return _date.fromisoformat(str(s)[:10])


def repair_shares(conn, dry_run=False, codes=None):
    """份额数据修复总入口：先并非交易日孤儿行，再按相邻交易日重算 shares_added。

    默认作用域 = lofarb 标的清单（unified_fund_list）；codes='ALL' 才全库。
    """
    res = merge_nontrading_share_rows(conn, dry_run=dry_run, codes=codes)
    scanned, updated = recompute_shares_added(conn, codes=codes, dry_run=dry_run)
    res.update({"scanned": scanned, "updated": updated})
    return res
