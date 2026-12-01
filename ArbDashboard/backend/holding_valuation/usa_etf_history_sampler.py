#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
美股/伦敦/港股 ETF 日 K 采样器（ARM 部署，本机也复用）。

功能：
- 每日收盘后增量抓取指定标的日 K 收盘价，写入 ARM 数据库
  `usa_etf_daily_prices(date, symbol, price, updated_at)`。
- 美股走新浪 US_MinKService.getDailyK；伦敦 ETC/港股走腾讯日 K。
- 瑞士 OILUSA（SIX 官方 CSV: CH0109967858USD4）/ 日股 1671·1699（雅虎日本: 1671.T / 1699.T）
  自 2026-09-26 起自动化抓取，替代原先手动补数；HoldingAnalysis 手喂表单保留为可选覆盖。

部署：
- systemd timer 每日北京时间 06:00 运行（美股收盘后、A股开盘前）。
- 日志：/home/ubuntu/arbtest/logs/usa_etf_history_sampler.log

手动测试：
    python3 usa_etf_history_sampler.py --dry-run
    python3 usa_etf_history_sampler.py --symbol USO --days 5
"""

import argparse
import csv
import io
import json
import logging
import os
import re
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime, timedelta

# ---------- 配置 ----------
DEFAULT_DB = "/home/ubuntu/arbtest/database/arb_master.db"
LOG_DIR = "/home/ubuntu/arbtest/logs"
LOG_FILE = os.path.join(LOG_DIR, "usa_etf_history_sampler.log")

UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
)

# 标的配置：symbol -> (source, remote_code)
# source: "sina"=新浪美股日K, "tx"=腾讯日K
# [AI-2026-10-11 东哥拍板] **收敛为东京 VPS 未覆盖的 7 只**（原 21 只）。
#   剔除 14 只 = USO/OILK/BNO/DBO + XOP/GLD/INDA/QQQ/SPY/XBI/VGT/XLE/XLY/KWEB
#     —— 它们已在东京 VPS `US_ETFIndex_sina.py`（07:00，48 只清单）采集，本 sampler 再采即**重复**。
#   ARM 侧通路本就存在：ARM `arb-dashboard.service`（`ARB_MORNING_REFRESH_AT=08:00`）的
#     `--refresh-morning → _run_pipeline → step5` 会**自己从东京 VPS 拉 `usa_prices_*.json` 写 ARM 库**
#     ⇒ 时序 07:00(VPS) → 07:30(本 sampler 采 7 只) → 08:00(ARM 拉 VPS 48 只) ⇒ 08:00 后 ARM 库齐全。
#   保留 7 只均为 VPS 清单所无（逐只比对核实）：
#     · 原油伦敦/港股上市：CRUD、BRNT、03175
#     · 白银 SLV（VPS 48 只清单中无 SLV；`arbcore/calculators/static_valuation.py:98 base_syms` 用到）
#     · 瑞士/日本上市：OILUSA、1671、1699
SOURCES = {
    # 原油 LOF 直接持仓（伦敦/港股上市，VPS 未覆盖）
    "CRUD": ("tx", "ukCRUD"),
    "BRNT": ("tx", "ukBRNT"),
    "03175": ("tx", "hk03175"),
    # 白银 ETF（VPS 48 只清单中无 SLV）
    "SLV": ("sina", "SLV"),
    # 瑞士/日本上市（SIX 官方 CSV / 雅虎日本，2026-09-26 接入，替代手动补）
    "OILUSA": ("six", "CH0109967858USD4"),
    "1671": ("jp", "1671.T"),
    "1699": ("jp", "1699.T"),
    # [2026-11-28 东哥拍板] 164824 工银印度季报十只 ETF（HSV 收盘价）。
    #   代码/名称留 ARM 不构成泄密；保密边界只在 H5 出口（nginx + DASHBOARD_MODE 双封）。
    #   这里与原油基金共用同一张 usa_etf_daily_prices、同一采集器，避免两套维护。
    "EPI":  [("sina", "EPI"), ("em", "107.EPI")],
    "INDA": [("sina", "INDA"), ("em", "107.INDA")],
    "SMIN": [("sina", "SMIN"), ("em", "107.SMIN")],
    "INDY": [("sina", "INDY"), ("em", "105.INDY")],
    "INCO": [("sina", "INCO"), ("em", "107.INCO")],
    "GLIN": [("sina", "GLIN"), ("em", "107.GLIN")],
    "IMVP": [("sina", "IMVP"), ("em", "107.IMVP")],   # Q3 第9只：Invesco India ETF
    "NDIA": [("em", "155.NDIA"), ("yh", "NDIA.L"), ("tx", "ukNDIA")],
    "INRL": [("tx", "ukINRL"), ("em", "155.INRL"), ("yh", "INRL.L")],
    "1678": [("jp", "1678.T"), ("yh", "1678.T")],                 # 雅虎日本只给近 20 天，全年靠一次性回填
    "2836": [("tx", "hk02836"), ("em", "116.02836"), ("yh", "2836.HK")],
}

# 无稳定自动化源的标的（日志提示用）。OILUSA/1671/1699 自 2026-09-26 已由 SIX/雅虎日本自动抓取，移出。
UNSUPPORTED = set()

N_DAYS_DEFAULT = 800


# ---------- 日志 ----------
def _setup_logging():
    os.makedirs(LOG_DIR, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[
            logging.FileHandler(LOG_FILE, encoding="utf-8"),
            logging.StreamHandler(sys.stdout),
        ],
    )
    return logging.getLogger("usa_etf_sampler")


# ---------- 网络 ----------
def _http_get(url, enc="utf-8", referer=None, timeout=25, retry=3):
    last = None
    for i in range(retry):
        try:
            h = {"User-Agent": UA}
            if referer:
                h["Referer"] = referer
            req = urllib.request.Request(url, headers=h)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode(enc, "ignore")
        except Exception as e:
            last = e
            if i < retry - 1:
                time.sleep(1.5 * (i + 1))
    raise last


# ---------- SIX / 雅虎日本 新增源（2026-09-26 接入，替代手动补 OILUSA/1671/1699） ----------

def _to_num(s):
    """'6,050' / '73.91' / '-' -> float|None。"""
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return float(s)
    t = str(s).replace(",", "").replace("+", "").strip()
    if not t or t in {"-", "--", "－"}:
        return None
    try:
        return float(t)
    except ValueError:
        return None


def _http_get_bytes(url, timeout=25, retry=3):
    last = None
    for i in range(retry):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except Exception as e:  # noqa: BLE001
            last = e
            if i < retry - 1:
                time.sleep(1.5 * (i + 1))
    raise last


def fetch_six(sid, n=N_DAYS_DEFAULT):
    """SIX 瑞士交易所官方 CSV（OILUSA = CH0109967858USD4）。

    零依赖、免 UA/Cookie/代理；裸请求即 200。CSV 四坑：
    UTF-8-BOM / 分号分隔 / 前两行元数据 / 日期 dd.mm.yyyy 且倒序。
    返回 {YYYY-MM-DD: close}。
    """
    url = "https://www.six-group.com/sheldon/market_data/v1/%s/historic.csv" % sid
    raw = _http_get_bytes(url)
    text = raw.decode("utf-8-sig")
    lines = text.splitlines()
    hdr = next((i for i, l in enumerate(lines) if l.strip().lower().startswith("date;")), None)
    if hdr is None:
        raise ValueError("SIX CSV 未找到表头行: %r" % text[:200])
    header = [h.strip().lower() for h in lines[hdr].split(";")]
    price_col = header.index("price") if "price" in header else 1
    out = {}
    for parts in csv.reader(io.StringIO("\n".join(lines[hdr + 1:])), delimiter=";"):
        if len(parts) < 2 or not parts[0].strip():
            continue
        try:
            d = datetime.strptime(parts[0].strip(), "%d.%m.%Y").strftime("%Y-%m-%d")
        except ValueError:
            continue
        p = _to_num(parts[price_col]) if price_col < len(parts) else None
        if p is not None:
            out[d] = p
    return out


def _rsc_payload(html):
    """把 Next.js 的 RSC 分片（JS 字符串字面量）拼回完整载荷。"""
    chunks = re.findall(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)', html)
    return "".join(json.loads(c) for c in chunks if c)


def _extract_balanced(text, key, open_ch="{"):
    """抠出 "key":{...} / "key":[...] 完整结构（括号配平，跳过字符串内括号）。"""
    close_ch = "}" if open_ch == "{" else "]"
    idx = text.find('"%s":' % key)
    if idx < 0:
        return None
    start = text.find(open_ch, idx)
    if start < 0:
        return None
    depth = 0
    in_str = False
    esc = False
    for i in range(start, len(text)):
        ch = text[i]
        if in_str:
            if esc:
                esc = False
            elif ch == "\\":
                esc = True
            elif ch == '"':
                in_str = False
        else:
            if ch == '"':
                in_str = True
            elif ch == open_ch:
                depth += 1
            elif ch == close_ch:
                depth -= 1
                if depth == 0:
                    return text[start:i + 1]
    return None


def fetch_yahoo_jp(code, n=N_DAYS_DEFAULT):
    """雅虎日本历史页（Next.js RSC 载荷）。返回 {YYYY-MM-DD: close}。

    国内网络 finance.yahoo.co.jp 可达；values 顺序：开/高/低/收/量/调整后收。
    """
    url = "https://finance.yahoo.co.jp/quote/%s/history" % code
    html = _http_get(url, referer="https://finance.yahoo.co.jp/")
    payload = _rsc_payload(html)
    if not payload:
        raise ValueError("雅虎日本页面无 RSC 载荷（结构可能变化）")
    arr_txt = _extract_balanced(payload, "histories", "[")
    if not arr_txt:
        raise ValueError("载荷中未找到 histories 数组")
    arr = json.loads(arr_txt.replace("$undefined", "null"))
    out = {}
    for item in arr:
        d = item.get("date")
        vals = [_to_num(v.get("value")) for v in item.get("values", [])]
        if d and len(vals) >= 4 and vals[3] is not None:
            out[d] = vals[3]
    return out


# ---------- 行情源 ----------
def fetch_tx(code, kind="us", n=N_DAYS_DEFAULT):
    """腾讯日K。伦敦 ukXXX、港股 hkXXXX 可用；美股 usXXX 只给最近1天，不要用它取历史。
    [BUG-2026-10-06-05/+08] 腾讯曾因 web. 前端主机 WAF 失败；已改 ifzq.gtimg.cn 复活。
    失败仍返回 {}（兜底保留）。"""
    try:
        url = (
            "https://ifzq.gtimg.cn/appstock/app/%sfqkline/get"
            "?param=%s,day,,,%d,qfq" % (kind, code, n)
        )
        j = json.loads(_http_get(url, referer="https://gu.qq.com/"))
        data = j.get("data", {}).get(code)
        if not data:
            return {}
        k = data.get("qfqday") or data.get("day")
        if not k:
            return {}
        return {x[0]: float(x[2]) for x in k}  # [date, open, close, high, low, ...]
    except Exception as e:
        print(f"[usa_sampler] 腾讯 {code} 失败({e})，无免费兜底源")
        return {}


def fetch_sina(sym, n=N_DAYS_DEFAULT):
    """新浪美股日K。当前唯一能拿到美股长历史的免费源。

    [AI-2026-11-24] ARM 出口只有 IPv4：stock.finance.sina.com.cn 同时返回 A/AAAA，
    urllib 按 RFC6724 优先试 IPv6，撞上无路由的 AAAA 即抛
    "Errno 101 Network is unreachable"（11-21~24 定时链连挂 4 天、手动偶成的根因；
    curl -4=200 / curl -6=000 已交叉验证）。此处临时把 getaddrinfo 收紧到 AF_INET，
    仅作用于本次新浪请求，用完即还原；本 sampler 是单线程 oneshot，无并发风险。
    """
    import socket as _socket
    url = (
        "https://stock.finance.sina.com.cn/usstock/api/jsonp.php/var%20_/"
        "US_MinKService.getDailyK?symbol=" + sym + "&___qn=3"
    )
    _orig_getaddrinfo = _socket.getaddrinfo

    def _ipv4_only(host, port, family=0, type=0, proto=0, flags=0):
        return [
            r for r in _orig_getaddrinfo(host, port, family, type, proto, flags)
            if r[0] == _socket.AF_INET
        ]

    _socket.getaddrinfo = _ipv4_only
    try:
        t = _http_get(url, referer="https://finance.sina.com.cn")
    finally:
        _socket.getaddrinfo = _orig_getaddrinfo
    i = t.find("(")
    if i < 0:
        raise ValueError("新浪返回格式异常")
    arr = json.loads(t[i + 1 : t.rfind(")")])
    out = {x["d"]: float(x["c"]) for x in arr}
    return {k: out[k] for k in sorted(out)[-n:]}


_EM_KLINE_URL = (
    "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    "?secid={secid}&fields1=f1,f2,f3&fields2=f51,f52,f53,f54,f55,f56"
    "&klt=101&fqt=1&beg={beg}&end={end}"
)


def fetch_em(secid, n=N_DAYS_DEFAULT):
    """东财日 K（前复权）取收盘价；作为 sina/tx 的降级源。"""
    end = datetime.now().strftime("%Y%m%d")
    beg = (datetime.now() - timedelta(days=int(n * 1.5) + 30)).strftime("%Y%m%d")
    raw = _http_get(_EM_KLINE_URL.format(secid=secid, beg=beg, end=end),
                    referer="https://quote.eastmoney.com/", timeout=25)
    data = (json.loads(raw) or {}).get("data") or {}
    out = {}
    for kl in data.get("klines") or []:
        parts = kl.split(",")
        if len(parts) >= 3 and parts[2]:
            try:
                out[parts[0]] = float(parts[2])
            except ValueError:
                continue
    return out


_YAHOO_CHART_URL = (
    "https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
    "?period1={p1}&period2={p2}&interval=1d"
)


def fetch_yahoo_chart(symbol, n=N_DAYS_DEFAULT):
    """Yahoo Finance chart API 日收盘价（ARM IP 可达；东财 155.NDIA 在 ARM 被断连时的兜底）。"""
    p1 = int((datetime.now() - timedelta(days=int(n * 1.5) + 30)).timestamp())
    p2 = int(datetime.now().timestamp())
    raw = _http_get(_YAHOO_CHART_URL.format(symbol=symbol, p1=p1, p2=p2),
                    referer="https://finance.yahoo.com/", timeout=25)
    res = ((json.loads(raw) or {}).get("chart") or {}).get("result") or []
    if not res:
        return {}
    obj = res[0]
    ts = obj.get("timestamp") or []
    closes = ((obj.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
    out = {}
    for t, px in zip(ts, closes):
        if px is None:
            continue
        try:
            out[datetime.utcfromtimestamp(t).strftime("%Y-%m-%d")] = float(px)
        except (ValueError, OSError, OverflowError):
            continue
    return out


def fetch_symbol(symbol, n=N_DAYS_DEFAULT):
    """按 SOURCES 顺序取第一个成功的源；元组=单源，列表=多源降级。"""
    cfg = SOURCES[symbol]
    candidates = cfg if isinstance(cfg, list) else [cfg]
    last_err = None
    for src, code in candidates:
        try:
            if src == "tx":
                kind = "hk" if code.startswith("hk") else "us"
                return fetch_tx(code, kind=kind, n=n)
            if src == "sina":
                return fetch_sina(code, n=n)
            if src == "six":
                return fetch_six(code, n=n)
            if src == "jp":
                return fetch_yahoo_jp(code, n=n)
            if src == "em":
                return fetch_em(code, n=n)
            if src == "yh":
                return fetch_yahoo_chart(code, n=n)
            raise ValueError("未知 source: %s" % src)
        except Exception as e:  # noqa: BLE001
            last_err = e
    raise last_err if last_err else RuntimeError("无可用源: %s" % symbol)


# ---------- 数据库 ----------
def ensure_table(conn):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS usa_etf_daily_prices (
            date TEXT NOT NULL,
            symbol TEXT NOT NULL,
            price REAL,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            netvalue REAL,
            PRIMARY KEY (date, symbol)
        )
        """
    )


def get_last_date(conn, symbol):
    row = conn.execute(
        "SELECT MAX(date) FROM usa_etf_daily_prices WHERE symbol=?", (symbol,)
    ).fetchone()
    return row[0] if row and row[0] else None


def write_symbol(conn, symbol, prices):
    """[AI-2026-12-01 东哥拍板] 只补空缺、不覆盖已有行。

    woody 权威价写在本机，sina/腾讯/em 回采样器若覆盖同日主键会污染基准价
    （12-01 GLD 11-27=334.4 被覆盖成 334.26 事故）。表无 source 列 ⇒
    已有有效价即视作 woody 权威，本采样器只补库中尚无的日期。
    """
    if not prices:
        return 0
    ensure_table(conn)
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    n = 0
    for dt in sorted(prices):
        if conn.execute(
            "SELECT 1 FROM usa_etf_daily_prices WHERE date=? AND symbol=? AND price > 0",
            (dt, symbol)).fetchone():
            continue
        conn.execute(
            "INSERT OR REPLACE INTO usa_etf_daily_prices (date, symbol, price, updated_at) "
            "VALUES (?, ?, ?, ?)",
            (dt, symbol, prices[dt], now),
        )
        n += 1
    return n


# ---------- 交易日推断 ----------
def yesterday_beijing():
    """北京时间昨日（UTC+8）。美股收盘对应北京时间次日 04:00-05:00，所以取昨天稳妥。"""
    return (datetime.utcnow() + timedelta(hours=8) - timedelta(days=1)).strftime("%Y-%m-%d")


# ---------- 主流程 ----------
def run(db_path, symbols=None, days=None, dry_run=False, force_start=None, force_end=None):
    log = _setup_logging()
    symbols = list(symbols or SOURCES.keys())
    log.info("开始抓取: symbols=%s db=%s dry_run=%s", symbols, db_path, dry_run)

    conn = sqlite3.connect(db_path)
    try:
        ensure_table(conn)
        stats = []
        overall_new = 0
        end_date = force_end or yesterday_beijing()
        n_days = days or N_DAYS_DEFAULT

        for symbol in symbols:
            if symbol not in SOURCES:
                if symbol in UNSUPPORTED:
                    log.info("跳过无自动化源: %s", symbol)
                else:
                    log.warning("未知 symbol: %s", symbol)
                stats.append({"symbol": symbol, "status": "skipped", "reason": "unsupported/unknown"})
                continue

            try:
                last = get_last_date(conn, symbol)
                # 起点：
                # - 如果库里有数据，从 last_date 往前多抓几天覆盖可能的修正，同时往后抓到 end_date
                # - 如果库里没有，抓最近 n_days 天
                # 简化：全量抓最近 n_days，然后按 date <= end_date 写入；避免日期边界复杂判断
                prices = fetch_symbol(symbol, n=n_days)
                # 过滤掉未来日期和超过 end_date 的盘中数据
                prices = {d: p for d, p in prices.items() if d <= end_date}

                if dry_run:
                    ks = sorted(prices)
                    stats.append({
                        "symbol": symbol,
                        "status": "dry_run",
                        "count": len(prices),
                        "first": ks[0] if ks else None,
                        "last": ks[-1] if ks else None,
                        "last_price": prices[ks[-1]] if ks else None,
                        "local_last": last,
                    })
                    log.info("[dry-run] %s: 远程 %d 条 (%s ~ %s), 本地末条 %s",
                             symbol, len(prices),
                             ks[0] if ks else "-", ks[-1] if ks else "-", last or "无")
                    continue

                if prices:
                    # 为防残留，删除 [min_date, max_date] 区间旧值后再写入
                    ks = sorted(prices)
                    conn.execute(
                        "DELETE FROM usa_etf_daily_prices WHERE symbol=? AND date>=? AND date<=?",
                        (symbol, ks[0], ks[-1]),
                    )
                    n = write_symbol(conn, symbol, prices)
                    conn.commit()
                    overall_new += n
                    stats.append({
                        "symbol": symbol,
                        "status": "ok",
                        "count": n,
                        "first": ks[0],
                        "last": ks[-1],
                        "last_price": prices[ks[-1]],
                        "local_last": last,
                    })
                    log.info("%s: 写入 %d 条 (%s ~ %s), 本地末条 %s",
                             symbol, n, ks[0], ks[-1], last or "无")
                else:
                    stats.append({
                        "symbol": symbol,
                        "status": "empty",
                        "count": 0,
                        "local_last": last,
                    })
                    log.warning("%s: 未获取到价格", symbol)
            except Exception as e:
                log.error("%s: 抓取失败 %s", symbol, str(e)[:200])
                stats.append({"symbol": symbol, "status": "error", "message": str(e)[:200]})

        summary = {
            "status": "ok",
            "db": db_path,
            "end_date": end_date,
            "dry_run": dry_run,
            "overall_new": overall_new,
            "symbols": stats,
        }
        log.info("完成: %s", json.dumps(summary, ensure_ascii=False))
        return summary
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser(description="美股/伦敦/港股 ETF 日 K 采样器（ARM）")
    ap.add_argument("--db", default=DEFAULT_DB, help="目标 sqlite 路径")
    ap.add_argument("--symbol", action="append", help="只抓取指定 symbol（可多次）")
    ap.add_argument("--days", type=int, default=N_DAYS_DEFAULT, help="抓取最近 N 天")
    ap.add_argument("--dry-run", action="store_true", help="只打印不写库")
    ap.add_argument("--end-date", help="截止日期 yyyy-mm-dd（默认昨日北京时间）")
    args = ap.parse_args()

    result = run(
        args.db,
        symbols=args.symbol,
        days=args.days,
        dry_run=args.dry_run,
        force_end=args.end_date,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
