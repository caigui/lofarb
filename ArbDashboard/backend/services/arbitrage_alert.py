#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""套利机会提醒服务（移植自 auto/TWS/palmmicro.py 的提醒逻辑）。

来源逻辑（web/python/TWS/palmmicro.py::_processPriceAndSize + SendGroupMsg）：
  1. 实时算溢价 Percent = 场内价 / 估算净值 - 1
  2. 触发阈值：
       - 折价 溢价 < -1.0% 且方向 SELL（卖基金、买海外）
       - 溢价 溢价 > +0.5% 且方向 BUY （买基金、卖海外）
  3. 反复触达去重（同一基金同一方向同一档位在冷却期内不重复发），避免刷屏
  4. 推送到群（原为企业微信，本实现改走 dingtalk_utils.DingTalkNotifier）

本模块只做「判断 + 组装消息 + 去重 + 发送」，实时估值复用 lofarb 现成的
fund_service.get_unified_dashboard_data（rt_val / rt_premium）与
arbcore.analysis.analyze_realtime（对冲数量），不重复造取价轮子。

⚠️ 单位约定（2026-12-20 核对，务必保持）：
  fund_service 主看板的 rt_premium / static_premium / si_premium 都是**百分数**
  （`round((lof_ask1 / rt_val - 1) * 100, 3)`，例：-0.839 表示 -0.839%），
  本模块的 TH_BUY / TH_SELL 同样以百分数为单位（0.5 = +0.5%，-1.0 = -1.0%）。
  千万不要再按小数（0.005 / -0.01）去比较，否则折价时几乎必然触发。

⚠️ 与 auto 原逻辑的差异（本人明确标注，不假装等价）：
  auto 的触发条件里有一项 `iMktSize >= 100`，那是**通达信盘口实时挂单手数**（流动性门槛）。
  lofarb 的数据链里没有盘口档位数据，硬凑「对冲股数 >= 100」是两码事，故：
    · 门槛参数 MIN_HEDGE_QTY 默认 0 = 不启用（只做溢价阈值判断）；
    · 消息里的「理论对冲」= 每 10 万份 LOF 对应的理论对冲股数，仅作下单参考，不是流动性判断。

用法：
    from services.arbitrage_alert import scan_and_alert
    result = scan_and_alert()          # 扫描全部关注基金，命中则发钉钉
"""
import logging
import os
import sys
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

# 独立脚本运行时把项目根（含 arbcore）加入 sys.path；FastAPI 内导入时 main.py 已处理。
_PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if _PROJECT_ROOT not in sys.path:
    sys.path.insert(0, _PROJECT_ROOT)
_BACKEND_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if _BACKEND_ROOT not in sys.path:
    sys.path.insert(0, _BACKEND_ROOT)

logger = logging.getLogger("arb.alert")

# ── 阈值（百分数单位，可用环境变量覆盖）──
TH_BUY = float(os.environ.get("ARB_ALERT_TH_BUY_PCT", "0.5"))     # 溢价 > +0.5% → BUY
TH_SELL = float(os.environ.get("ARB_ALERT_TH_SELL_PCT", "-1.0"))  # 折价 < -1.0% → SELL
# 对冲数量下限：0 = 不启用（默认）。lofarb 无盘口挂单量，不能用它冒充 auto 的 iMktSize 流动性门槛。
MIN_HEDGE_QTY = int(os.environ.get("ARB_ALERT_MIN_HEDGE_QTY", "0"))
# 同一基金同一档位再次提醒的最小间隔（秒），默认 30 分钟
COOLDOWN_SECONDS = int(os.environ.get("ARB_ALERT_COOLDOWN", "1800"))
# 对冲数量的名义规模：每 10 万份 LOF 对应的理论对冲股数
NOMINAL_LOF_QTY = int(os.environ.get("ARB_ALERT_NOMINAL_QTY", "100000"))

# 默认扫描的套利基金清单（auto _tgprivate.arSymbolKey 的 20 只；去前缀）
# 可用环境变量 ARB_ALERT_FUNDS 覆盖为逗号分隔代码，或传 funds 参数。
DEFAULT_FUNDS = [
    "501018", "513350", "159502", "159518", "159985", "160719", "160723",
    "161116", "161125", "161127", "161129", "161130", "161226", "162411",
    "162415", "163208", "164701", "164824", "164906", "165513",
]

# 去重状态（进程内）：
#   key   = 基金代码
#   value = {'sig': '方向|溢价档位', 'at': 上次发送时刻}
# 规则：
#   · 同一基金、同一方向、溢价档位（保留 2 位小数）未变 → 冷却期内不重发，
#     冷却期过后再提醒一次（提醒作用，不是只发一次就永久静音）；
#   · 档位变化 / 方向翻转 → 立即重发；
#   · 本轮已评估但不再达标（回落）→ 清掉记忆，下次再达标立刻重发。
_sent_state: Dict[str, Dict[str, Any]] = {}

_notifier = None
_notifier_failed_at = 0.0
_NOTIFIER_RETRY_SECONDS = 60  # 加载失败后的重试间隔（不再永久缓存 False）


def _load_notifier_cls():
    """加载 DingTalkNotifier 类（支持 backend 目录不在 sys.path 的场景）。"""
    try:
        from dingtalk_utils import DingTalkNotifier
        return DingTalkNotifier
    except ImportError:
        pass
    import importlib.util
    path = os.path.join(_BACKEND_ROOT, "dingtalk_utils.py")
    if not os.path.exists(path):
        raise ImportError(f"未找到 {path}")
    spec = importlib.util.spec_from_file_location("dingtalk_utils", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.DingTalkNotifier


def _get_notifier():
    """惰性加载钉钉发送器；失败不永久缓存，60 秒后可重试。"""
    global _notifier, _notifier_failed_at
    if _notifier is not None:
        return _notifier
    now = time.time()
    if _notifier_failed_at and (now - _notifier_failed_at) < _NOTIFIER_RETRY_SECONDS:
        return None
    try:
        _notifier = _load_notifier_cls()()
        _notifier_failed_at = 0.0
        return _notifier
    except Exception as e:
        logger.error(f"[套利提醒] 钉钉发送器加载失败（{_NOTIFIER_RETRY_SECONDS}s 后重试）: {e}")
        _notifier_failed_at = now
        return None


def _resolve_funds(funds: Optional[List[str]]) -> List[str]:
    if funds:
        return [str(f).strip() for f in funds if str(f).strip()]
    env = os.environ.get("ARB_ALERT_FUNDS", "").strip()
    if env:
        return [f.strip() for f in env.split(",") if f.strip()]
    return list(DEFAULT_FUNDS)


def _fmt_pct(v: float) -> str:
    """v 已是百分数（0.62 表示 0.62%），带正负号展示。"""
    return f"{v:+.2f}%"


def _hedge_info(code: str, price: float) -> Optional[Dict[str, Any]]:
    """估算理论对冲数量：每 NOMINAL_LOF_QTY 份 LOF 对应的对冲标的股数/份数。

    优先用 analyze_realtime(lof_qty=100000) 拿权威结果（与 H5 详情页同源）。
    返回 {'qty': int, 'symbols': str}，算不出返回 None（宁缺毋假，此时消息里标「暂缺」）。
    """
    if price is None or price <= 0:
        return None
    try:
        from arbcore.analysis import analyze_realtime as _ar
        res = _ar(code, lof_qty=NOMINAL_LOF_QTY, current_price=price)
    except Exception as e:
        logger.debug(f"[{code}] 对冲数量估算失败: {e}")
        return None
    if not res:
        return None
    q = res.get("quantity")
    if not isinstance(q, dict):
        return None
    mode = q.get("mode")
    if mode == "basket":
        bd = q.get("breakdown") or {}
        total = bd.get("total") if isinstance(bd, dict) else None
        if isinstance(total, dict) and total:
            qty = sum(int(v) for v in total.values() if isinstance(v, (int, float)))
            return {"qty": int(qty), "symbols": "/".join(str(k) for k in total.keys())}
        return None
    if q.get("etf_qty"):
        return {"qty": int(q["etf_qty"]), "symbols": str(q.get("symbol") or "")}
    # etf 模式但 hedge 因子缺失 → analyze_realtime 返回 {'error': ...}，无 etf_qty
    return None


def _check_one(code: str, row: Dict[str, Any]) -> Tuple[Optional[Dict[str, Any]], bool]:
    """扫描单只基金：算溢价 → 判方向 → 算理论对冲量 → 命中则返回提醒数据。

    row 来自 get_unified_dashboard_data 的一行（批量一次拉全清单，避免逐只重复取行情）。

    Returns:
        (hit_or_None, evaluated)：evaluated=True 表示该基金本轮确实取到了估值数据
        （用于去重状态清理：只有「评估过但不再达标」才清记忆）。
    """
    if not row:
        return None, False
    rt_val = row.get("rt_val")
    if not rt_val:
        return None, False
    try:
        rt_val = float(rt_val)
    except (TypeError, ValueError):
        return None, False
    if rt_val <= 0:
        return None, False

    # 溢价：主口径 rt_premium（= LOF卖一 / rt_val - 1，单位 %）
    premium = row.get("rt_premium")
    ask1 = row.get("lof_ask1")
    price = None
    prem_src = "卖一"
    if premium is not None:
        try:
            premium = float(premium)
            price = float(ask1) if ask1 else float(row.get("realtime_price") or row.get("price") or 0)
        except (TypeError, ValueError):
            premium = None
    if premium is None:
        # 卖一缺失（集合竞价/临时停牌/非活跃）→ 退用现价，且消息里明确标注口径
        _p = row.get("realtime_price") or row.get("price")
        try:
            _p = float(_p) if _p else 0.0
        except (TypeError, ValueError):
            _p = 0.0
        if _p <= 0:
            return None, False
        premium = (_p / rt_val - 1.0) * 100.0
        price = _p
        prem_src = "现价(非卖一)"

    direction = "BUY" if premium >= 0 else "SELL"
    hit = ((direction == "BUY" and premium > TH_BUY) or
           (direction == "SELL" and premium < TH_SELL))
    if not hit:
        return None, True

    hedge = _hedge_info(code, price)
    if MIN_HEDGE_QTY > 0:
        if not hedge or hedge.get("qty", 0) < MIN_HEDGE_QTY:
            logger.debug(f"[{code}] 对冲数量={hedge and hedge.get('qty')} < {MIN_HEDGE_QTY}, 跳过")
            return None, True

    name = row.get("fund_name") or code
    if hedge:
        hedge_line = f"- 理论对冲：约 {hedge['qty']} 份 {hedge['symbols']}（按 {NOMINAL_LOF_QTY // 10000} 万份 LOF 计）\n"
    else:
        hedge_line = "- 理论对冲：暂缺（该基金无 hedge 因子/篮子权重，需人工确认）\n"

    act_buy = "买基金 / 卖海外" if direction == "BUY" else "卖基金 / 买海外"
    msg = (
        f"### 套利机会 · {code} {name}\n"
        f"- 方向：**{direction}**（{act_buy}）\n"
        f"- 实时溢价：**{_fmt_pct(premium)}**（{prem_src} / 实时估值）\n"
        f"- 场内价：{price:.3f} ｜ 实时估值：{rt_val:.3f}\n"
        f"{hedge_line}"
        f"- 时间：{datetime.now().strftime('%H:%M:%S')}"
    )
    return {
        "code": code, "name": name, "direction": direction,
        "premium_pct": premium, "price": price, "rt_val": rt_val,
        "hedge_qty": hedge["qty"] if hedge else None,
        "hedge_symbols": hedge["symbols"] if hedge else "",
        "premium_src": prem_src,
        "sig": f"{direction}|{premium:.2f}",
        "message": msg,
        "title": f"套利提醒 {code} {name} {_fmt_pct(premium)} {direction}",
    }, True


def scan_and_alert(
    funds: Optional[List[str]] = None,
    fund_service=None,
    dry_run: bool = False,
    force: bool = False,
) -> Dict[str, Any]:
    """扫描关注基金，命中阈值的发钉钉提醒。

    Args:
        funds: 基金代码列表；None 用环境变量/默认 20 只
        fund_service: FundService 实例；None 时惰性创建
        dry_run: True 只返回命中结果、不真正发送（用于验证）
        force: True 忽略去重（每次都发）
    Returns:
        {'scanned': int, 'hits': [...], 'sent': int, 'skipped': int, 'errors': [...]}
    """
    codes = _resolve_funds(funds)
    if fund_service is None:
        try:
            from services.fund_service import FundService
            from services.market_data_service import MarketDataService
            from arbcore.database.db_manager import DatabaseManager
            db = DatabaseManager()
            mds = MarketDataService(db)
            fund_service = FundService(db, mds)
        except Exception as e:
            logger.error(f"[套利提醒] FundService 初始化失败: {e}")
            return {"scanned": 0, "hits": [], "sent": 0, "skipped": 0, "errors": [str(e)]}

    # 一次批量取全部标的的主看板数据（单只逐次调用要重复取行情，20 只要几十秒）
    try:
        dash = fund_service.get_unified_dashboard_data(watchlist=codes) or []
    except Exception as e:
        logger.error(f"[套利提醒] 取主看板数据失败: {e}")
        return {"scanned": len(codes), "hits": [], "sent": 0, "skipped": 0, "errors": [str(e)]}
    rows = {str(r.get("fund_code") or r.get("code") or ""): r for r in dash if isinstance(r, dict)}

    hits: List[Dict[str, Any]] = []
    errors: List[str] = []
    evaluated = set()
    for code in codes:
        row = rows.get(code)
        if row is None:
            errors.append(f"{code}: 主看板未返回该标的")
            continue
        try:
            r, ok = _check_one(code, row)
            if ok:
                evaluated.add(code)
            if r:
                hits.append(r)
        except Exception as e:
            errors.append(f"{code}: {e}")
            logger.warning(f"[套利提醒] {code} 扫描异常: {e}")

    # 回落清记忆：本轮评估过、但不再达标的基金，下次达标应立刻重发
    for code in evaluated:
        if not any(h["code"] == code for h in hits):
            _sent_state.pop(code, None)

    sent = 0
    skipped = 0
    if hits and not dry_run:
        notifier = _get_notifier()
        if notifier is None:
            errors.append("钉钉发送器不可用（缺 dingtalkchatbot 或 webhook 配置）")
        else:
            now = datetime.now()
            for r in hits:
                key = r["code"]
                st = _sent_state.get(key)
                if not force and st and st.get("sig") == r["sig"]:
                    age = (now - st["at"]).total_seconds()
                    if age < COOLDOWN_SECONDS:
                        skipped += 1
                        continue
                try:
                    ok = notifier.send_alert(r["message"], r["title"])
                    if ok:
                        _sent_state[key] = {"sig": r["sig"], "at": now}
                        sent += 1
                except Exception as e:
                    errors.append(f"{r['code']} 发送失败: {e}")
                    logger.warning(f"[套利提醒] {r['code']} 发送失败: {e}")

    return {"scanned": len(codes), "hits": hits, "sent": sent,
            "skipped": skipped, "errors": errors}


def _in_trading_window() -> bool:
    """A股交易时段门控：交易日 09:30-11:30 / 13:00-15:00 才扫描。

    非交易日/非时段静默跳过，避免空跑与无效告警。
    注意 is_trading_day 的签名是 (exchange, d)：此前误写成 is_trading_day(now)，
    exchange 收到 datetime → 走不到 A_SHARE 分支（chinese_calendar）→ 兜底只剩
    `d.weekday() < 5`，国庆/春节等法定假日会被判成交易日，故显式传 'A_SHARE' + now.date()。
    """
    now = datetime.now()
    try:
        from arbcore.utils.market_calendar import is_trading_day
        if not is_trading_day('A_SHARE', now.date()):
            return False
    except Exception as e:
        logger.debug(f"[套利提醒] 交易日历不可用，退回周末判断: {e}")
        if now.weekday() >= 5:
            return False
    t = now.time()
    from datetime import time as _t
    return (_t(9, 30) <= t <= _t(11, 30)) or (_t(13, 0) <= t <= _t(15, 0))


async def run_scheduler(interval: int = 30, fund_service=None):
    """后台定时扫描循环：交易时段内每 interval 秒扫一次，命中则发钉钉。

    在 FastAPI lifespan 里 asyncio.create_task(run_scheduler(...)) 即可。
    扫描是同步重活（取价/估值），放到线程池执行，不阻塞事件循环。
    """
    import asyncio
    logger.info(f"[套利提醒] 定时调度器已启动，间隔 {interval}s（仅交易时段扫描；"
                f"阈值 BUY>{TH_BUY:+.2f}% SELL<{TH_SELL:+.2f}% 冷却 {COOLDOWN_SECONDS}s）")
    while True:
        try:
            await asyncio.sleep(interval)
            if not _in_trading_window():
                continue
            loop = asyncio.get_running_loop()
            result = await loop.run_in_executor(
                None, lambda: scan_and_alert(fund_service=fund_service))
            if result.get("hits"):
                logger.info(f"[套利提醒] 本轮命中 {len(result['hits'])} 条，发送 {result['sent']} 条")
                for h in result["hits"]:
                    logger.info(f"  → {h['code']} {h['direction']} {_fmt_pct(h['premium_pct'])} 对冲量{h['hedge_qty']}")
        except asyncio.CancelledError:
            logger.info("[套利提醒] 定时调度器已停止")
            break
        except Exception as e:
            logger.warning(f"[套利提醒] 调度轮次异常（不影响后续）: {e}")


if __name__ == "__main__":
    import json
    logging.basicConfig(level=logging.INFO)
    dry = "--dry-run" in sys.argv
    result = scan_and_alert(dry_run=dry)
    print(json.dumps(result, ensure_ascii=False, indent=2, default=str))
