# -*- coding: utf-8 -*-
"""local_base_prices.py — 本地估值基准价「抓取 + 只补空」原语（2026-12-23）

本地估值链路（local_basket_weights → compute_local_valuation）要求「基准日」
（最新 nav>0 日）的每个组件在 usa_etf_daily_prices 都有 price>0，否则整只基金
直接返回 None（不伪装）。本模块只做两件事：

  1. fetch_close(symbol, n)：按符号形态选公开源取日线收盘，返回 ({date: close}, source)。
       SH/SZ 前缀  → 腾讯 A 股   fqkline
       .L（伦敦）  → 腾讯伦敦    usfqkline ukXXX（n 最大 800）
       .T（东京）  → 雅虎日本    历史页分页（Next.js RSC 载荷，每页 20 条）
       5 位数字    → 腾讯港股    hkfqkline
       其余（US）  → 新浪美股    US_MinKService.getDailyK
  2. fill_missing(conn, wanted)：把 wanted={symbol: {date: price}} 中「缺行或 price<=0」
     的写入 usa_etf_daily_prices，并逐行记审计表 local_base_price_fill。
     **已有正价一律不覆盖**（与 step5 / sync 脚本同一「只补空」语义，绝不覆盖 woody 口径）。

单一实现，三处复用：
  - database/sync_local_base_prices.py            （手工/定时补齐 CLI）
  - database/fit_local_basket_weights.py          （拟合 --apply 后补基准价）
  - ArbDashboard/backend/scheduler/daily_updater.py（流水线每日补最新净值日缺口）
"""
import json
import os
import re
import time
import urllib.request
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Tuple

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36')

FILL_TABLE = 'local_base_price_fill'

# 腾讯伦敦/港股单次最多 800 根（实测 800 → 800 条），再大没有意义
_TX_MAX_N = 800


# ── HTTP ────────────────────────────────────────────────────────────────

def http_get(url: str, ref: Optional[str] = None, enc: str = 'utf-8', timeout: int = 20,
             retry: int = 2) -> str:
    last = None
    for i in range(retry):
        try:
            headers = {'User-Agent': UA}
            if ref:
                headers['Referer'] = ref
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode(enc, 'ignore')
        except Exception as e:  # noqa: BLE001
            last = e
            if i < retry - 1:
                time.sleep(1.0)
    raise last


# ── 各源日线 ─────────────────────────────────────────────────────────────

def sina_us_daily(sym: str, n: Optional[int] = None) -> Dict[str, float]:
    """新浪美股日K → {date: close}。URL 必须用字符串拼接（含 ___qn=3，不能用 % 格式化）。"""
    u = ('https://stock.finance.sina.com.cn/usstock/api/jsonp.php/var%20_/'
         'US_MinKService.getDailyK?symbol=' + sym + '&___qn=3')
    t = http_get(u, 'https://finance.sina.com.cn')
    a = json.loads(t[t.find('(') + 1:t.rfind(')')])
    out = {}
    for x in a:
        c = x.get('c')
        if c in (None, ''):
            continue
        try:
            v = float(c)
        except (TypeError, ValueError):
            continue
        if v > 0 and x.get('d'):
            out[str(x['d'])[:10]] = v
    if n:
        ks = sorted(out)[-int(n):]
        out = {k: out[k] for k in ks}
    return out


def tx_daily(kind: str, code: str, n: int = _TX_MAX_N) -> Dict[str, float]:
    """腾讯日K → {date: close}。kind=fqkline(A股) / hkfqkline(港股) / usfqkline(伦敦等)。"""
    n = max(1, min(int(n), _TX_MAX_N))
    u = 'https://ifzq.gtimg.cn/appstock/app/%s/get?param=%s,day,,,%d,qfq' % (kind, code, n)
    j = json.loads(http_get(u, 'https://gu.qq.com/'))
    d = (j.get('data') or {}).get(code) or {}
    k = d.get('qfqday') or d.get('day') or []
    out = {}
    for x in k:
        try:
            v = float(x[2])
            if v > 0 and x[0]:
                out[str(x[0])[:10]] = v
        except (TypeError, ValueError, IndexError):
            pass
    return out


def _yahoo_jp_page(code: str, page: int) -> Dict[str, float]:
    """雅虎日本历史页第 page 页（Next.js RSC 载荷）→ {date: close}。"""
    url = 'https://finance.yahoo.co.jp/quote/%s/history?page=%d' % (code, page)
    html = http_get(url, 'https://finance.yahoo.co.jp/')
    chunks = re.findall(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)', html)
    payload = ''.join(json.loads(x) for x in chunks if x)
    idx = payload.find('"histories":')
    if idx < 0:
        raise ValueError('雅虎日本页面无 histories')
    start = payload.find('[', idx)
    depth = 0
    instr = False
    esc = False
    for i in range(start, len(payload)):
        ch = payload[i]
        if instr:
            if esc:
                esc = False
            elif ch == '\\':
                esc = True
            elif ch == '"':
                instr = False
        else:
            if ch == '"':
                instr = True
            elif ch == '[':
                depth += 1
            elif ch == ']':
                depth -= 1
                if depth == 0:
                    arr = json.loads(payload[start:i + 1].replace('$undefined', 'null'))
                    out = {}
                    for it in arr:
                        vals = [str(v.get('value') or '').replace(',', '') for v in it.get('values', [])]
                        if it.get('date') and len(vals) >= 4 and vals[3]:
                            try:
                                v = float(vals[3])
                                if v > 0:
                                    out[str(it['date'])[:10]] = v
                            except ValueError:
                                pass
                    return out
    raise ValueError('雅虎日本 histories 解析失败')


def yahoo_jp_daily(code: str, pages: int = 20, sleep: float = 0.2) -> Dict[str, float]:
    """雅虎日本历史页翻页聚合 → {date: close}（每页约 20 条，遇到空页/无新日期即止）。"""
    out: Dict[str, float] = {}
    for pg in range(1, max(1, int(pages)) + 1):
        try:
            part = _yahoo_jp_page(code, pg)
        except Exception:
            break
        new = 0
        for d, v in part.items():
            if d not in out:
                out[d] = v
                new += 1
        if new == 0:
            break
        if pg < pages:
            time.sleep(sleep)
    return out


def fetch_close(symbol: str, n: int = 120) -> Tuple[Dict[str, float], str]:
    """按符号形态选源，返回 ({date: close}, source_name)。失败抛异常。

    n 只对腾讯（A股/伦敦/港股，最大 800）与新浪美股（截尾）生效；
    雅虎日本按 n 折算页数（每页 ~20 条）。
    """
    s = str(symbol or '').strip()
    if s[:2] in ('SH', 'SZ'):
        return tx_daily('fqkline', s.lower(), n), 'tx_a_share'
    if s.endswith('.L'):
        return tx_daily('usfqkline', 'uk' + s[:-2], n), 'tx_london'
    if s.endswith('.T'):
        pages = max(1, (int(n) + 19) // 20)
        return yahoo_jp_daily(s, pages=pages), 'yahoo_jp'
    if s.isdigit() and len(s) == 5:
        return tx_daily('hkfqkline', 'hk' + s, n), 'tx_hk'
    return sina_us_daily(s, n=n), 'sina_us'


# ── 只补空入库 ───────────────────────────────────────────────────────────

def ensure_fill_table(conn) -> None:
    conn.execute(f"""
        CREATE TABLE IF NOT EXISTS {FILL_TABLE} (
            date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            price REAL NOT NULL,
            source TEXT,
            filled_at TEXT,
            PRIMARY KEY (date, symbol)
        )
    """)


def fill_missing(conn, wanted: Dict[str, Dict[str, float]],
                 source_by_symbol: Optional[Dict[str, str]] = None,
                 now: Optional[str] = None) -> Dict[str, Any]:
    """把 wanted={symbol: {date: price}} 中缺行/price<=0 的写入 usa_etf_daily_prices。

    语义与 step5 本地兜底一致：**已有正价的行一律不动**（不覆盖 woody/官方口径）。
    每个真正写入的行都记一条 local_base_price_fill（审计 + 可回滚）。
    返回 {'inserted','updated','kept','filled':[(date,symbol,price,source)],'skipped':[(date,symbol)]}。
    """
    ensure_fill_table(conn)
    now = now or datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    stats: Dict[str, Any] = {'inserted': 0, 'updated': 0, 'kept': 0, 'filled': [], 'skipped': []}
    for sym in sorted(wanted):
        series = wanted[sym] or {}
        src = (source_by_symbol or {}).get(sym, '')
        for d in sorted(series):
            px = series[d]
            try:
                px = float(px)
            except (TypeError, ValueError):
                continue
            if not (px > 0):
                continue
            row = conn.execute(
                'SELECT price FROM usa_etf_daily_prices WHERE date=? AND symbol=?', (d, sym)
            ).fetchone()
            if row is not None and row[0] is not None and float(row[0]) > 0:
                stats['kept'] += 1
                continue
            if row is None:
                cur = conn.execute(
                    'INSERT OR IGNORE INTO usa_etf_daily_prices (date, symbol, price, updated_at) '
                    'VALUES (?, ?, ?, ?)', (d, sym, px, now))
                if cur.rowcount:
                    stats['inserted'] += 1
                else:
                    stats['kept'] += 1
                    continue
            else:
                cur2 = conn.execute(
                    'UPDATE usa_etf_daily_prices SET price=?, updated_at=? '
                    'WHERE date=? AND symbol=? AND (price IS NULL OR price<=0)',
                    (px, now, d, sym))
                if not cur2.rowcount:
                    stats['kept'] += 1
                    continue
                stats['updated'] += 1
            conn.execute(
                f'INSERT OR REPLACE INTO {FILL_TABLE} (date, symbol, price, source, filled_at) '
                'VALUES (?, ?, ?, ?, ?)', (d, sym, px, src, now))
            stats['filled'].append((d, sym, px, src))
    conn.commit()
    return stats


# ── 每日流水线：本地权重组件基准价缺口补齐 ───────────────────────────────

DEFAULT_LOCAL_CONFIG = ('arbcore', 'config', 'local_basket_weights.json')


def _resolve_config(config_path: Optional[str] = None) -> str:
    if config_path:
        return config_path
    here = os.path.dirname(os.path.abspath(__file__))
    # arbcore/fetchers/local_base_prices.py -> arbcore/config/local_basket_weights.json
    cand = os.path.join(os.path.dirname(here), *DEFAULT_LOCAL_CONFIG[1:])
    if os.path.exists(cand):
        return cand
    cand2 = os.path.abspath(os.path.join(here, '..', '..', *DEFAULT_LOCAL_CONFIG))
    return cand2


def sync_latest_gaps(conn, config_path: Optional[str] = None, max_symbols: int = 40,
                     history_days: int = 3, sleep: float = 0.15,
                     log=None) -> Dict[str, Any]:
    """补齐「本地篮子基金最新净值基准日」缺失的组件收盘价（只补空，不覆盖）。

    背景：local_valuation._resolve_base_day 要求基准日（最新 nav>0 日）全部组件在
    usa_etf_daily_prices 有 price>0，缺任一个整只返 None。老 step5 的符号清单来自
    symbol_master / YAML，不含 local_basket_weights 里的 CRUD.L/BRNT.L/1699.T/1671.T/BNO 等，
    新拟合/新增组件当天必然缺基准价。此函数每天跑一次，只对缺口 symbol 发请求。

    - 基准日：每只基金 unified_fund_history 最新 nav>0 日；同时回看最近 history_days 个
      nav>0 日（默认 5，覆盖 T+1 净值回填导致的基准日切换）。
    - 只处理缺口行；fetch_close 每个 symbol 只请求一次（n=max(120, history_days*2+20)）。
    - 任一步失败只记 log，不影响流水线。
    返回 {'symbols': 缺口符号数, 'inserted': n, 'updated': n, 'kept': n, 'missing': [...]}。
    """
    cfg_path = _resolve_config(config_path)
    rep: Dict[str, Any] = {'symbols': 0, 'inserted': 0, 'updated': 0, 'kept': 0,
                           'missing': [], 'filled': []}
    try:
        with open(cfg_path, encoding='utf-8') as f:
            cfg = json.load(f)
    except Exception as e:  # noqa: BLE001
        if log:
            log('[local_base_prices] 读配置失败: %s (%s)' % (cfg_path, e))
        return rep

    wanted: Dict[str, set] = {}
    try:
        for fund in cfg.get('funds') or []:
            code = str(fund.get('code') or '').strip()
            if not code:
                continue
            try:
                dates = [r[0] for r in conn.execute(
                    "SELECT date FROM unified_fund_history WHERE fund_code=? AND nav>0 "
                    "ORDER BY date DESC LIMIT ?", (code, max(1, int(history_days)))).fetchall()]
            except Exception:
                dates = []
            if not dates:
                continue
            for comp in fund.get('components') or []:
                sym = str(comp.get('symbol') or '').strip()
                if not sym:
                    continue
                # 跳过两类无需/无法在此补价的符号：
                #   ^XXX-EU / ^XXX-JP / ^XXX-HK —— 合成指数占位，local_valuation 会先
                #       resolve_base_symbol 折叠成 USO/GLD 等主符号再查基准价；
                #   SH/SZ 前缀 —— A 股 ETF 组件，腾讯 fqkline 对该类请求返回 501，
                #       且其基准价由 step4/老链路维护（当前 32 只最新净值日均已齐）。
                if sym.startswith('^') or sym[:2] in ('SH', 'SZ'):
                    continue
                for d in dates:
                    try:
                        row = conn.execute(
                            'SELECT price FROM usa_etf_daily_prices WHERE date=? AND symbol=?',
                            (d, sym)).fetchone()
                    except Exception:
                        row = None
                    if row is None or row[0] is None or float(row[0]) <= 0:
                        wanted.setdefault(sym, set()).add(d)
    except Exception as e:  # noqa: BLE001
        if log:
            log('[local_base_prices] 扫描缺口失败: %s' % e)
        return rep

    if not wanted:
        return rep
    syms = sorted(wanted)[:max(1, int(max_symbols))]
    rep['symbols'] = len(syms)
    n_fetch = max(120, int(history_days) * 2 + 20)
    payload: Dict[str, Dict[str, float]] = {}
    src_by: Dict[str, str] = {}
    for s in syms:
        try:
            ser, src = fetch_close(s, n=n_fetch)
        except Exception as e:  # noqa: BLE001
            rep['missing'].append(s)
            if log:
                log('[local_base_prices] 取价失败 %s: %s' % (s, e))
            continue
        hit = {d: ser[d] for d in wanted[s] if d in ser and ser[d] > 0}
        if hit:
            payload[s] = hit
            src_by[s] = src
        else:
            rep['missing'].append(s)
    if payload:
        st = fill_missing(conn, payload, source_by_symbol=src_by)
        rep['inserted'] = st['inserted']
        rep['updated'] = st['updated']
        rep['kept'] = st['kept']
        rep['filled'] = st['filled']
    return rep
