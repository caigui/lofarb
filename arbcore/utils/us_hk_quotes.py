# -*- coding: utf-8 -*-
"""[2026-12-21] 美股 / 港股 HTTP 批量兜底行情源（不占 IB / 富途额度）

为什么需要它
------------
服务器实测（2026-12-21 10:58 / 11:03 两份日志）三个叠加故障把 QDII欧美 / QDII亚洲
的实时估值全部打成「无」：
  1) 未装 ibapi → 12 只 IB 核心池永远拿不到价；
  2) 富途订阅额度硬上限 100（1 标的 = 1 额度，仅 ORDER_BOOK），而最新日篮子去重后
     758 个成分里有 653 个美股/港股（542 港股 + 111 美股 + BRK.B），超额度 6 倍多；
  3) lof_config.yaml 的 symbol_sources 只声明了 377 个符号，未声明的 654 个在
     get_symbol_source 直接 KeyError → fund_service 判 _basket_missing_etf。

本模块用一支「纯 HTTP、不占任何券商额度」的批量源补齐：
  · 新浪 hq.sinajs.cn  美股 gb_<ticker>（[1]最新 / [21]夜盘价 / [26]昨收）
                       港股 rt_hk<code>（[6]最新 / [9]买一 / [10]卖一 / [3]昨收）
  · 腾讯 qt.gtimg.cn   美股 us<XXX>（[3]最新 / [9][19]真实买一卖一 / [30]时间）
                       港股 hk<XXXXX>（[3]最新；[9][10] 实测非真实盘口 → 不给 bid）

两条通道的分工（实测结论，勿轻易改）
------------------------------------
  · 新浪：港股有真实买一/卖一（估值口径要求用买一）；美股夜盘时段 [1] 冻结、
    [21] 才是活价。**但新浪单次 list= URL 有长度上限**（实测 300 个 rt_hk 键
    ~3.3KB 正常，400 个 ~4.4KB 全空串）且同一秒连发多片会被限流 → 只能发 1 片。
    因此新浪片只装「优先级最高、字节预算内」的符号（调用方按权重排好序传入）。
  · 腾讯：单次可批量 150~200 个键、713 个 offshore 符号 0.5s 全取回、**美股有真实
    买一卖一**；缺点是港股买一卖一不可信（[9]=最新价、[10]=0），且**美股盘前/夜盘
    只给上一交易日收盘价**（[30] 时间戳可判）。→ 所以腾讯只做兜底；夜盘时段美股
    必须走新浪。

对外入口只有 get_us_hk_quotes(symbols)，返回
    {symbol(大写去后缀): {'symbol','price','bid','ask','bid_size','ask_size',
                          'prev_close','source'}}
无行情的符号不在返回里。symbols 的**顺序即优先级**（新浪片按序装满为止）。
"""
import re
import time
import logging
import threading

import requests

logger = logging.getLogger(__name__)

_TX_TTL = 3.0                # 腾讯侧缓存 TTL（与新窗口对齐）
_TX_CACHE = {}               # symbol -> (ts, quote|None)
_TX_LOCK = threading.Lock()
_TX_CHUNK = 150              # 腾讯单次批量上限（实测 200 键 0.5s 取回 713 个符号）
_TX_LAST = 0.0
_TX_INTERVAL = 0.5           # 腾讯与新浪不同域名：不走 3s 全局锁，只做轻量自节流
_TX_SESSION = None

# [2026-12-21] 统一结果缓存：批量预热后，线程池里对每个 symbol 的单查直接命中内存，
#   不会退化成 N 次单标的 HTTP 请求。TTL 与看板快照周期(3s)对齐。
_Q_TTL = 15.0
_Q_CACHE = {}                # symbol -> (ts, quote)
_Q_LOCK = threading.Lock()
_Q_MISS = {}                 # symbol -> (ts, None) 负缓存，防止反复打网络
_MISS_TTL = 15.0

# [2026-12-21] 单飞批量刷新：get_one 缓存过期时**不再**单标的打新浪（新浪走 3s 全局
#   节流锁 sina_throttle，176s 首屏的元凶），而是用最近一次 prefetch 的符号清单做
#   一次批量刷新（约 0.5s），同一时刻只允许一个线程刷（_PF_LOCK），其余线程等锁后
#   直接命中新缓存。这样 N 个并发 hit-miss 也只产生 1 次新浪请求。
_PF_LOCK = threading.Lock()
_PF_SYMBOLS = []             # 最近一次 prefetch 的有序符号（顺序=新浪片优先级）
_PF_TS = 0.0                 # 上次批量刷新时间
_PF_MIN_GAP = 1.0            # 两次批量刷新最小间隔（防止抖动时刷爆新浪）

# 新浪单片 URL 预算（字节，含 list= 前缀之外的部分）。实测 3.3KB 正常、4.4KB 全空，
# 取 3200 留安全余量。
_SINA_URL_BUDGET = 3200
_SINA_PREFIX = 'http://hq.sinajs.cn/list='


def _tx_session():
    global _TX_SESSION
    if _TX_SESSION is None:
        s = requests.Session()
        s.proxies.update({"http": None, "https": None})
        _TX_SESSION = s
    return _TX_SESSION


def _f(v, d=0.0):
    try:
        x = float(v)
        return x if x == x else d      # NaN 过滤
    except Exception:
        return d


def _norm(sym: str) -> str:
    s = str(sym or '').strip().upper().lstrip('^')
    for suf in ('-EU', '-JP', '-HK'):
        if s.endswith(suf):
            s = s[: -len(suf)]
            break
    return s


def is_us_night_now() -> bool:
    """是否美股夜盘时段（北京）；口径与 ib_reader.is_us_night_session() 一致。"""
    import datetime
    now = datetime.datetime.now()
    summer = 3 <= now.month <= 11
    start = datetime.time(8, 0) if summer else datetime.time(9, 0)
    end = datetime.time(15, 50) if summer else datetime.time(16, 50)
    return 0 <= now.weekday() <= 4 and start <= now.time() < end


def _is_hk(sym):
    return bool(re.fullmatch(r'[0-9]{5}', sym))


def _is_us(sym):
    return bool(re.fullmatch(r'[A-Za-z]{1,5}', sym))


def _is_uk(sym):
    """伦敦上市（.L）—— 腾讯 uk<代码> 支持（CRUD.L / BRNT.L 等 ETC）。"""
    return bool(re.fullmatch(r'[A-Za-z0-9]{1,6}\.L', sym))


def _is_jp(sym):
    """东京上市（.T）—— 腾讯不支持，走雅虎日本报价页。"""
    return bool(re.fullmatch(r'[A-Za-z0-9]{1,5}\.T', sym))


def _is_us_dot(sym):
    """美股带点 ticker（BRK.B / BF.B 等类别股）。"""
    return bool(re.fullmatch(r'[A-Za-z]{1,5}\.[A-Za-z]', sym))


def _sina_key(sym: str):
    if _is_hk(sym):
        return 'rt_hk' + sym
    if _is_us_dot(sym):
        # [2026-12-23] 新浪美股带点 ticker 的写法是把 "." 换成 "$"：gb_brk$b
        #   （实测 gb_brk.b 返回空串、gb_brkb 返回 2019 年僵尸行，只有 gb_brk$b 是真数据）。
        #   缺这条时 BRK.B 在夜盘永远取不到价 → 159577/513850 整只基金变 '-'。
        return 'gb_' + sym.lower().replace('.', '$')
    if re.fullmatch(r'[A-Za-z]{1,5}', sym):
        return 'gb_' + sym.lower()
    return None


def _tx_key(sym: str):
    if _is_hk(sym):
        return 'hk' + sym
    if _is_uk(sym):
        return 'uk' + sym[:-2]      # 腾讯伦敦：ukCRUD / ukBRNT
    if re.fullmatch(r'[A-Za-z]{1,5}', sym):
        return 'us' + sym
    if re.fullmatch(r'[A-Za-z]{1,5}\.[A-Za-z]', sym):
        return 'us' + sym       # 腾讯支持 BRK.B（新浪 gb_ 不支持带点）
    return None


# ── 解析 ────────────────────────────────────────────────────────────────

def _parse_sina(sym: str, raw: str, night: bool):
    if not raw:
        return None
    p = raw.split(',')
    if _is_hk(sym):
        # rt_hk：0英文名 1中文名 2今开 3昨收 4最高 5最低 6最新 9买一 10卖一 17日期 18时间
        if len(p) < 11:
            return None
        price = _f(p[6])
        if price <= 0:
            return None
        bid = _f(p[9])
        ask = _f(p[10])
        return {
            'symbol': sym,
            'price': price,
            'bid': bid if bid > 0 else None,
            'ask': ask if ask > 0 else None,
            'bid_size': 0,
            'ask_size': 0,
            'prev_close': _f(p[3]) or None,
            'source': '新浪港股',
        }
    # gb_（美股）：1最新 21夜盘价 26昨收
    if len(p) < 27:
        return None
    last = _f(p[1])
    pre = _f(p[21])
    price = pre if (night and pre > 0) else last
    if price <= 0:
        price = last if last > 0 else pre
    if price <= 0:
        return None
    return {
        'symbol': sym,
        'price': price,
        'bid': None,
        'ask': None,
        'bid_size': 0,
        'ask_size': 0,
        'prev_close': _f(p[26]) or None,
        'source': '新浪美股(夜盘)' if (night and pre > 0) else '新浪美股',
    }


def _parse_tx(key: str, raw: str, sym: str, night: bool):
    if not raw or len(raw) < 40:
        return None
    p = raw.split('~')
    if len(p) < 35:
        return None
    price = _f(p[3])
    if price <= 0:
        return None
    if _is_hk(sym):
        return {
            'symbol': sym,
            'price': price,
            'bid': None,          # 腾讯港股 [9] 实测=最新价、[10]=0，不是真实盘口
            'ask': None,
            'bid_size': 0,
            'ask_size': 0,
            'prev_close': _f(p[4]) or None,
            'source': '腾讯港股',
        }
    if _is_uk(sym):
        # [2026-12-22] 伦敦 ETC（CRUD / BRNT）：结构与美股同（[3]最新 [9]/[19]买一卖一
        #   [30]时间戳为伦敦当地时间）。不做美股夜盘的"当日时间戳"判定（时区不同会误杀）。
        # [2026-12-23] 实测 [9]/[19] 对 ETC 并非真实盘口：ukCRUD [3]=16.79 [9]=12.02 [19]=17.57，
        #   ukBRNT [3]=98.13 [9]=78.00 [19]=103.50；而 local_valuation._quote_price 优先取 bid，
        #   会把现价错取成 12.02/78.00（约 -28%/-20%）。正常伦敦股票盘口价差 <1%
        #   （ukLLOY 92.66/93.02 vs 92.98，ukHSBA 1201.0/1201.4），故任一侧偏离现价 >10%
        #   即判定该 ETC 的盘口字段不可信，bid/ask 一并置 None（只保留 price）。
        bid = _f(p[9]) if len(p) > 9 else 0.0
        ask = _f(p[19]) if len(p) > 19 else 0.0
        if ((bid > 0 and abs(bid / price - 1.0) > 0.10)
                or (ask > 0 and abs(ask / price - 1.0) > 0.10)):
            bid = 0.0
            ask = 0.0
        return {
            'symbol': sym,
            'price': price,
            'bid': bid if bid > 0 else None,
            'ask': ask if ask > 0 else None,
            'bid_size': int(_f(p[10])) if (len(p) > 10 and bid > 0) else 0,
            'ask_size': int(_f(p[20])) if (len(p) > 20 and ask > 0) else 0,
            'prev_close': _f(p[4]) or None,
            'source': '腾讯伦敦',
        }
    # 美股：夜盘时段 [3] 是上一交易日收盘价（[30] 时间戳可判）→ 不可当作实时价，
    # 宁缺毋假，交给调用方走新浪 [21] 或显式无价。
    if night:
        import datetime
        ts = str(p[30] or '')
        if not ts.startswith(datetime.datetime.now().strftime('%Y-%m-%d')):
            return None
    bid = _f(p[9]) if len(p) > 9 else 0.0
    ask = _f(p[19]) if len(p) > 19 else 0.0
    return {
        'symbol': sym,
        'price': price,
        'bid': bid if bid > 0 else None,
        'ask': ask if ask > 0 else None,
        'bid_size': int(_f(p[10])) if len(p) > 10 else 0,
        'ask_size': int(_f(p[20])) if len(p) > 20 else 0,
        'prev_close': _f(p[4]) or None,
        'source': '腾讯美股',
    }


# ── 腾讯兜底批量 ─────────────────────────────────────────────────────────

def _jp_quote(sym: str, timeout=8.0):
    """[2026-12-22] 日股东证（.T）报价：雅虎日本报价页的 Next.js RSC 载荷。

    腾讯 / 新浪均不支持 2644.T；雅虎日本（finance.yahoo.co.jp）国内可达且为实时价
    （RSC priceBoard.board.price，japanUpdateTime 为东证收盘时刻）。只抽"最新价"一个
    字段，取不到就返回 None（不伪装）。带 15s 缓存，避免线程池反复抓同一页面。
    """
    now = time.time()
    with _Q_LOCK:
        e = _Q_CACHE.get(sym)
        if e and now - e[0] < _Q_TTL:
            return e[1]
    try:
        import json as _json
        hdr = {'User-Agent': ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) '
                              'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36')}
        r = _tx_session().get('https://finance.yahoo.co.jp/quote/' + sym, headers=hdr, timeout=timeout)
        if r.status_code != 200:
            return None
        chunks = re.findall(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)', r.text)
        if not chunks:
            return None
        payload = ''.join(_json.loads(c) for c in chunks if c)
        m = re.search(r'"priceBoard":\{.*?"price":\{"value":"([\d,\.]+)"\}', payload, re.S)
        if not m:
            return None
        px = float(m.group(1).replace(',', ''))
        if px <= 0:
            return None
        tm = re.search(r'"japanUpdateTime":"([\d:]+)"', payload)
        q = {
            'symbol': sym,
            'price': px,
            'bid': None,
            'ask': None,
            'bid_size': 0,
            'ask_size': 0,
            'prev_close': None,
            'source': '雅虎日本',
            'update_time': tm.group(1) if tm else '',
        }
        with _Q_LOCK:
            _Q_CACHE[sym] = (now, q)
        return q
    except Exception as e:
        logger.debug(f"[USHK-JP] {sym} 雅虎日本取价失败: {e}")
        return None


def _tx_fetch(symbols, timeout=4.0) -> dict:
    """腾讯批量抓取（带 3s TTL 缓存）。返回 {symbol: quote}。"""
    global _TX_LAST
    now = time.time()
    out, missing = {}, []
    with _TX_LOCK:
        for s in symbols:
            e = _TX_CACHE.get(s)
            if e and now - e[0] < _TX_TTL:
                if e[1]:
                    out[s] = e[1]
            else:
                missing.append(s)
    if not missing:
        return out

    keymap = {}
    ordered_keys = []
    for s in missing:
        k = _tx_key(s)          # 腾讯要求小写（hk00700 / usAAPL 大小写不敏感但 hk 必须小写）
        if k:
            if k.upper() not in keymap:
                ordered_keys.append(k)
            keymap[k.upper()] = s
    if not keymap:
        return out

    night = is_us_night_now()
    keys = ordered_keys
    sess = _tx_session()
    got = {}
    for i in range(0, len(keys), _TX_CHUNK):
        chunk = keys[i:i + _TX_CHUNK]
        wait = _TX_INTERVAL - (time.time() - _TX_LAST)
        if i == 0 and wait > 0:
            time.sleep(min(wait, _TX_INTERVAL))
        _TX_LAST = time.time()
        try:
            r = sess.get('http://qt.gtimg.cn/q=' + ','.join(chunk),
                         headers={'User-Agent': 'Mozilla/5.0'}, timeout=timeout)
            r.encoding = 'gbk'
            if r.status_code != 200:
                continue
            for part in r.text.split(';'):
                if '="' not in part:
                    continue
                code, raw = part.split('="', 1)
                code = code.strip()
                if code.startswith('v_'):
                    code = code[2:]
                sym = keymap.get(code.upper())
                if not sym:
                    continue
                q = _parse_tx(code, raw.strip().strip('"'), sym, night)
                if q:
                    got[sym] = q
        except Exception as e:
            logger.debug(f"[USHK-TX] 批量请求失败: {e}")

    ts = time.time()
    with _TX_LOCK:
        for s in missing:
            _TX_CACHE[s] = (ts, got.get(s))
    out.update(got)
    return out


# ── 对外入口 ────────────────────────────────────────────────────────────

def get_us_hk_quotes(symbols, timeout=5.0) -> dict:
    """批量取美股 / 港股行情（新浪优先、腾讯兜底）。

    Args:
        symbols: 原样符号（可带 ^ / -EU / -JP / -HK 后缀）。**顺序即优先级**：
                 新浪片（唯一一片）按该顺序装满到 URL 字节预算为止。
    Returns:
        {symbol(大写、去后缀): quote}；无行情的符号不在返回中。
    """
    if not symbols:
        return {}
    norm = []
    for s in symbols:
        n = _norm(s)
        if n and n not in norm:
            norm.append(n)
    if not norm:
        return {}

    # [2026-12-21] 新浪片（唯一一片）的容量分配：夜盘时段必须优先美股 ——
    #   此时腾讯美股 [3] 只有上一交易日收盘价（会被 _parse_tx 丢弃），美股只能靠
    #   新浪 gb_ 的 [21] 夜盘价；港股此时已收盘（腾讯给当日收盘价，够用）。
    #   非夜盘时段反过来：港股优先（新浪港股有真实买一/卖一），美股走腾讯有真实盘口。
    night = is_us_night_now()
    if night:
        norm.sort(key=lambda s: 0 if not _is_hk(s) else 1)

    # 1) 新浪：只发 1 片（受 URL 长度 + 同秒限流双重约束），按传入顺序装满预算
    sina_key_map, sina_keys, used = {}, [], len(_SINA_PREFIX)
    for s in norm:
        k = _sina_key(s)
        if not k:
            continue
        add = len(k) + (1 if sina_keys else 0)
        if used + add > _SINA_URL_BUDGET:
            continue              # 放不下 → 留给腾讯兜底
        used += add
        sina_key_map[k] = s
        sina_keys.append(k)

    out = {}
    if sina_keys:
        try:
            from arbcore.utils.sina_cache import get_sina_quotes
            raw_map = get_sina_quotes(sina_keys, timeout=timeout) or {}
            for k in sina_keys:
                s = sina_key_map[k]
                q = _parse_sina(s, raw_map.get(k) or '', night)
                if q:
                    out[s] = q
        except Exception as e:
            logger.debug(f"[USHK-SINA] 批量解析失败: {e}")

    # 2) 腾讯兜底：新浪没给到的（含带点 ticker、伦敦 .L）全部走腾讯
    rest = [s for s in norm if s not in out]
    if rest:
        try:
            out.update(_tx_fetch(rest))
        except Exception as e:
            logger.debug(f"[USHK-TX] 兜底失败: {e}")

    # 2b) [2026-12-22] 日股 .T：腾讯/新浪都不支持，单独走雅虎日本报价页（逐个，量很小）
    for s in [s for s in norm if s not in out and _is_jp(s)]:
        q = _jp_quote(s, timeout=timeout)
        if q:
            out[s] = q

    # 3) 写入统一结果缓存（供 get_one 单查命中，避免线程池逐个 symbol 打网络）
    ts = time.time()
    with _Q_LOCK:
        for s in norm:
            if s in out:
                _Q_CACHE[s] = (ts, out[s])
            else:
                _Q_MISS[s] = (ts, None)
    return out


def get_one(symbol: str, timeout=5.0):
    """单标的查询（命中统一缓存直接返回，不联网）。

    [2026-12-21] 缓存过期时不再单标的打新浪（新浪有 3s 全局串行锁 → 首屏 176s），
    改为「单飞批量刷新」：已 prefetch 过 → 用首选清单整批刷一次（0.5s 覆盖全部）；
    从未 prefetch（详情页直查）→ 只刷这一个符号。
    """
    n = _norm(symbol)
    if not n:
        return None
    now = time.time()
    with _Q_LOCK:
        e = _Q_CACHE.get(n)
        if e and now - e[0] < _Q_TTL:
            return e[1]
        m = _Q_MISS.get(n)
        if m and now - m[0] < _MISS_TTL:
            return None

    global _PF_TS
    acquired = _PF_LOCK.acquire(timeout=timeout + 2.0)
    try:
        # 抢到锁的线程先复查缓存（可能刚被上一个刷完的线程填好）
        now = time.time()
        with _Q_LOCK:
            e = _Q_CACHE.get(n)
            if e and now - e[0] < _Q_TTL:
                return e[1]
            m = _Q_MISS.get(n)
            if m and now - m[0] < _MISS_TTL:
                return None

        batch = list(_PF_SYMBOLS) or [n]
        if n not in batch:
            # [2026-12-21] 不在预热清单里的符号只查自己。调用方（看板/详情页）应尽量把
            #   所有可能用到的符号（含 YAML 篮子成分）传入 prefetch，否则每漏一个就是一次
            #   新浪 3s 全局锁等待。
            batch = [n]
        if not acquired:
            # 没抢到刷新权（其它线程正在刷）→ 不再自己发请求，直接返回当前缓存状态
            with _Q_LOCK:
                e = _Q_CACHE.get(n)
                return e[1] if e else None
        # 距离上次批量刷新太近（< _PF_MIN_GAP）→ 等一小会儿，避免抖动期连发被限流
        if _PF_TS:
            gap = _PF_MIN_GAP - (now - _PF_TS)
            if gap > 0:
                time.sleep(min(gap, _PF_MIN_GAP))
        # 批量刷新在锁内完成：其它线程等锁后直接命中新缓存，不会重复打网络
        _PF_TS = time.time()
        m2 = get_us_hk_quotes(batch, timeout=timeout)
        return m2.get(n)
    finally:
        if acquired:
            _PF_LOCK.release()


def prefetch(symbols, timeout=5.0):
    """批量预热（一次 HTTP 取回全部），无返回值。供看板/详情页在并发前调用。"""
    try:
        global _PF_SYMBOLS, _PF_TS
        ordered = []
        for s in (symbols or []):
            n = _norm(s)
            if n and n not in ordered:
                ordered.append(n)
        if ordered:
            _PF_SYMBOLS = ordered
            _PF_TS = time.time()
        return get_us_hk_quotes(symbols, timeout=timeout)
    except Exception as e:
        logger.debug(f"[USHK] prefetch 失败: {e}")
        return {}
