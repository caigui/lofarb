#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
  Brent(ICE 布伦特原油) 四时点冻结价采样器 —— 独立线，不碰 CL / futures_freeze_prices。

背景（2026-11-30 东哥拍板）：
  - 三原油 hrv 的 Brent 腿此前用 CL 冻点代理。群里 BZ主连−CL主连 日 close 价差图
    显示 6 个月内价差 3.6~8.8 美元/桶翻倍波动（9 月底 4.5→8.8），这是**跨品种基差**
    不是合约月差，用 CL 代理 Brent 腿会把这段波动直接吃进 hrv 误差。
  - 故「新增一条独立线」：Brent 独立采、独立存、独立推 BOT，不覆盖现有 CL 采样。
  - 合约口径：统一用**近月连续主力**（新浪 hf_OIL，当前跟随 2702），不分 BNO/BRNT
    各自月份。东哥原话"CL 也是不同月份用一根代理，误差不大没法避免；Brent 统一用
    近月即可，不追求太精准，有点误差可接受"。换月逻辑**以后再说**，本版不做。

与 CL 采样器的边界（务必守住）：
  - 落库只写 brent_freeze_prices；绝不 INSERT/DELETE futures_freeze_prices 一行。
  - 日志只写 brent_freeze.log；不读写 cl_freeze.log。
  - 通知独立一条（成功/失败都发），不与 CL 的成功通知合并、不互相覆盖。
  - NY 时间/交易日/行情解析为自包含拷贝（不 import cl_freeze_sampler），任一侧改动互不影响。

部署（待东哥确认后启用 timer）：
  - systemd timer：America/New_York 02:30 / 11:30 / 14:30 / 16:00 触发（按现有 cl-freeze.timer 同构）。
  - 非交易时段/周末/美股假日跳过；命中时点容错 ±10min。
  - 每条成功或失败均经 Hermes 推 Telegram（@dongge_inspect_bot），失败显式 ❌ 标注。

手动测试：
  python brent_freeze_sampler.py --point 1600 --dry-run   # 只抓价打印，不写库不通知
  python brent_freeze_sampler.py --point 1600             # 强制写今日 16:00 一行
  python brent_freeze_sampler.py --test-notify            # 只发一条测试 Telegram
  python brent_freeze_sampler.py --db /path/arb_master.db
"""

import argparse
import logging
import os
import re
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

# ---------- 配置 ----------
DEFAULT_DB = "/home/ubuntu/arbtest/database/arb_master.db"
LOG_DIR = "/home/ubuntu/arbtest/logs"
LOG_FILE = os.path.join(LOG_DIR, "brent_freeze.log")
SINA_BASE = "https://hq.sinajs.cn/list="
SINA_REF = "https://finance.sina.com.cn"
SINA_CODE = "hf_OIL"          # 新浪布伦特原油连续主力（当前跟随 2702 近月）
SYMBOL = "BZ"                 # 落库 symbol：BZ 主连（与群里那张价差图一致）
SRC = "sina_hf_OIL"

POINTS = {"0230": (2, 30), "1130": (11, 30), "1430": (14, 30), "1600": (16, 0)}
POINT_LABEL = {"0230": "02:30", "1130": "11:30", "1430": "14:30", "1600": "16:00"}
RETAIN_DAYS = 30              # 与 futures_freeze_prices 同口径，独立表自管

# Hermes 电报通道（与 cl_freeze_sampler 同账号，同环境变量注入）
HERMES_BIN = "/home/ubuntu/.local/bin/hermes"
NOTIFY_TARGET = os.environ.get("HERMES_NOTIFY_TARGET", "")

US_HOLIDAYS_2026 = {
    "2026-01-01", "2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25",
    "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2026-12-25",
}

# ---------- NY 时间（自包含，与 cl_freeze_sampler 同口径） ----------
try:
    from zoneinfo import ZoneInfo
    _NY = ZoneInfo("America/New_York")
except Exception:
    _NY = None


def _ny_offset_utc(dt_utc: datetime) -> int:
    year = dt_utc.year
    mar = datetime(year, 3, 1, tzinfo=timezone.utc)
    d, sundays, dst_start = mar, 0, None
    while d.month == 3:
        if d.weekday() == 6:
            sundays += 1
            if sundays == 2:
                dst_start = d.replace(hour=7)
                break
        d += timedelta(days=1)
    nov = datetime(year, 11, 1, tzinfo=timezone.utc)
    d, first_sunday = nov, None
    while d.month == 11:
        if d.weekday() == 6:
            first_sunday = d.replace(hour=6)
            break
        d += timedelta(days=1)
    if dst_start and first_sunday and dst_start <= dt_utc < first_sunday:
        return -4 * 3600
    return -5 * 3600


def ny_now() -> datetime:
    if _NY is not None:
        return datetime.now(_NY)
    dt_utc = datetime.now(timezone.utc)
    return dt_utc.astimezone(timezone(timedelta(seconds=_ny_offset_utc(dt_utc))))


def detect_point(now: datetime, tol_min: int = 10) -> str | None:
    hhmm = now.hour * 60 + now.minute
    for p, (h, m) in POINTS.items():
        if abs(hhmm - (h * 60 + m)) <= tol_min:
            return p
    return None


def is_trading_day(d: datetime) -> bool:
    if d.weekday() >= 5:
        return False
    return d.strftime("%Y-%m-%d") not in US_HOLIDAYS_2026


# ---------- 行情抓取 ----------
def sina_quote_time(fields: list[str]) -> str:
    if len(fields) >= 13:
        tm, dt = fields[6].strip(), fields[12].strip()
        if re.fullmatch(r"\d{2}:\d{2}:\d{2}", tm):
            return f"{dt} {tm}" if re.fullmatch(r"\d{4}-\d{2}-\d{2}", dt) else tm
    return ""


def fetch_brent() -> tuple[float, str]:
    """抓新浪 hf_OIL 连续主力现价。返回 (price, sina_time)。"""
    req = urllib.request.Request(
        SINA_BASE + SINA_CODE, headers={"Referer": SINA_REF, "User-Agent": "Mozilla/5.0"}
    )
    raw = urllib.request.urlopen(req, timeout=15).read().decode("gbk", "ignore")
    m = re.search(r'var hq_str_' + SINA_CODE + r'="(.*?)"', raw)
    if not m:
        raise ValueError(f"新浪返回未匹配到 {SINA_CODE} 行情")
    fields = m.group(1).split(",")
    price = None
    for f in fields:
        try:
            v = float(f.strip())
            if 1.0 < v < 1000.0:      # Brent 合理区间（与 CL 同阈值）
                price = v
                break
        except ValueError:
            continue
    if price is None:
        raise ValueError(f"新浪 {SINA_CODE} 未解析出有效价格")
    return price, sina_quote_time(fields)


# ---------- 落库（只写 brent_freeze_prices） ----------
CREATE_SQL = """
    CREATE TABLE IF NOT EXISTS brent_freeze_prices (
        id          INTEGER PRIMARY KEY AUTOINCREMENT,
        trade_date  TEXT NOT NULL,
        point       TEXT NOT NULL,
        symbol      TEXT NOT NULL,
        price       REAL NOT NULL,
        src         TEXT NOT NULL DEFAULT 'sina_hf_OIL',
        fetched_at  TEXT NOT NULL,
        UNIQUE(trade_date, point, symbol)
    )
"""


def write_row(db_path: str, trade_date: str, point: str, price: float,
              fetched_at: str) -> int:
    conn = sqlite3.connect(db_path)
    try:
        conn.execute(CREATE_SQL)
        conn.execute(
            "INSERT INTO brent_freeze_prices "
            "(trade_date, point, symbol, price, src, fetched_at) VALUES (?,?,?,?,?,?) "
            "ON CONFLICT(trade_date, point, symbol) DO UPDATE SET "
            "price=excluded.price, src=excluded.src, fetched_at=excluded.fetched_at",
            (trade_date, point, SYMBOL, price, SRC, fetched_at),
        )
        # 只清本表：保留最近 RETAIN_DAYS 天；绝不动 futures_freeze_prices
        d = datetime.strptime(trade_date, "%Y-%m-%d").date()
        cutoff = (d - timedelta(days=RETAIN_DAYS - 1)).strftime("%Y-%m-%d")
        cur = conn.execute("DELETE FROM brent_freeze_prices WHERE trade_date < ?", (cutoff,))
        if cur.rowcount:
            logging.getLogger("brent_freeze").info(
                "清理本表旧冻结价 %d 条（cutoff=%s）", cur.rowcount, cutoff)
        conn.commit()
        return 1
    finally:
        conn.close()


# ---------- 电报通知（成功/失败都发） ----------
def notify(trade_date: str, point: str, ok: bool,
           price: float | None = None, err: str = "") -> None:
    import subprocess
    log = logging.getLogger("brent_freeze")
    bj = datetime.now(timezone(timedelta(hours=8))).strftime("%H:%M:%S")
    if point == "TEST":
        msg = ("【Brent冻结价采样】通道测试\n"
               f"发送时间: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')}\n"
               "收到即代表 Brent 独立线的 BOT 提醒已就绪。")
    elif ok:
        msg = (f"{bj} Brent冻结价 {trade_date} point={point} "
               f"{SYMBOL}={price:.3f} → 落库成功 ✅")
    else:
        msg = (f"{bj} Brent冻结价 {trade_date} point={point} "
               f"❌ 采集失败（未落库）: {err[:120]}")
    if not NOTIFY_TARGET:
        log.warning("未配置 HERMES_NOTIFY_TARGET，跳过 Telegram（不影响采样）")
        return
    env = dict(os.environ)
    env.setdefault("HOME", "/home/ubuntu")
    for i in range(3):
        try:
            r = subprocess.run(
                [HERMES_BIN, "send", "--to", NOTIFY_TARGET, msg],
                capture_output=True, text=True, timeout=30, env=env,
            )
            if r.returncode == 0:
                log.info("Telegram 已发送 point=%s ok=%s", point, ok)
                return
            log.warning("Telegram 失败(%d/3) rc=%s err=%s",
                        i + 1, r.returncode, (r.stderr or "")[:200])
        except Exception as e:
            log.warning("Telegram 异常(%d/3): %s", i + 1, e)
        if i < 2:
            time.sleep(60)
    log.error("Telegram 最终失败（不影响采样主流程）")


# ---------- 主流程 ----------
def main() -> int:
    ap = argparse.ArgumentParser(description="Brent 近月连续四时点冻价采样器（独立线）")
    ap.add_argument("--point", choices=list(POINTS.keys()),
                    help="手动指定时点(测试用)，不指定按当前 NY 时间自动判定")
    ap.add_argument("--db", default=DEFAULT_DB, help="目标 sqlite 路径")
    ap.add_argument("--dry-run", action="store_true", help="只抓价打印，不写库不通知")
    ap.add_argument("--no-notify", action="store_true", help="不推 Telegram")
    ap.add_argument("--test-notify", action="store_true", help="仅发测试 Telegram")
    args = ap.parse_args()

    os.makedirs(LOG_DIR, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"),
                  logging.StreamHandler(sys.stdout)],
    )
    log = logging.getLogger("brent_freeze")

    if args.test_notify:
        notify(ny_now().strftime("%Y-%m-%d"), "TEST", True)
        return 0

    now = ny_now()
    trade_date = now.strftime("%Y-%m-%d")
    point = args.point or detect_point(now)
    if point is None:
        log.info("当前 NY 时间 %s 不命中任一采样点，跳过", now.strftime("%H:%M"))
        return 0
    if not args.point and not is_trading_day(now):
        log.info("%s 非美股交易日，跳过采样", trade_date)
        return 0

    # 抓价 → 无论成功失败都推 BOT
    err, price, sina_time = "", None, ""
    try:
        price, sina_time = fetch_brent()
        log.info("采样 trade_date=%s point=%s symbol=%s price=%.3f sina_time=%s",
                 trade_date, point, SYMBOL, price, sina_time)
    except Exception as e:
        err = str(e)
        log.error("抓取 %s 失败: %s", SINA_CODE, err)

    if price is None:
        if not args.dry_run and not args.no_notify:
            notify(trade_date, point, False, err=err)
        return 1

    if args.dry_run:
        log.info("[dry-run] 不写库不通知 db=%s %s=%.3f", args.db, SYMBOL, price)
        return 0

    fetched_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        write_row(args.db, trade_date, point, price, fetched_at)
        log.info("落库成功 brent_freeze_prices %s %s point=%s", trade_date, SYMBOL, point)
    except Exception as e:
        err = f"写库失败: {e}"
        log.error("%s", err)
        if not args.no_notify:
            notify(trade_date, point, False, err=err)
        return 1

    if not args.no_notify:
        notify(trade_date, point, True, price=price)
    return 0


if __name__ == "__main__":
    sys.exit(main())
