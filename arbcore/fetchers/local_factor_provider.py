# -*- coding: utf-8 -*-
"""local_factor_provider.py — 估值因子的 provider 抽象 + 本地权重 provider（灰度）

[2026-12-22 东哥需求] Woody 的 token / 网页爬虫都不稳定，先做最小改造：
  1. 把「因子来源」抽成 FactorProvider 接口，step1 按 provider 分组，单组失败只降级、不熔断；
  2. 本地 provider 只写**独立表** local_basket_weights，绝不碰 fund_basket_weights /
     unified_fund_list / fund_daily_factors，保证与 Woody 老链路完全隔离、可逐列核对；
  3. 前端新增「本地估值 / 本地溢价」两列读这条新链路，稳定一段时间后再删老逻辑。

设计约束（与项目铁律一致）：
  - 不伪装：缺基准价 / 缺实时价 / 缺汇率就返回 None，绝不拿陈旧值顶替；
  - 权重换代清理：写入前先按 (date, fund_code) 删旧行，避免权重和 > 100%；
  - 幂等：独立防刷标记 local_factor_batch，重复调用不重复写。
"""

import json
import os
import logging
from datetime import datetime, date
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)

LOCAL_SYNC_KEY = 'local_factor_batch'
LOCAL_TABLE = 'local_basket_weights'
_DEFAULT_CONFIG = os.path.abspath(
    os.path.join(os.path.dirname(__file__), '..', 'config', 'local_basket_weights.json')
)


class FactorProvider:
    """因子来源接口。新增数据源时实现本接口并注册到 get_provider。"""

    name = 'base'

    def covered_codes(self) -> List[str]:
        raise NotImplementedError

    def sync(self, sync_date: str, force: bool = False) -> Dict[str, Any]:
        """拉取/维护本 provider 的因子，返回报告 dict（含 ok / rows / warnings）。"""
        raise NotImplementedError

    def build_api_data(self, sync_date: str) -> Dict[str, Any]:
        """产出与 WoodyAPIService.process() 兼容的 api_data 结构（供将来切换入库通道复用）。

        灰度期**不调用 process() 写老表**，仅作为接口占位，避免污染 Woody 口径。
        """
        raise NotImplementedError


class LocalFactorProvider(FactorProvider):
    """本地权重 provider：读 arbcore/config/local_basket_weights.json → 写 local_basket_weights。"""

    name = 'local'

    def __init__(self, db=None, config_path: str = None):
        self.db = db
        self.config_path = config_path or _DEFAULT_CONFIG
        self.cfg = self._load_config()

    # ---------- 配置 ----------
    def _load_config(self) -> Dict[str, Any]:
        with open(self.config_path, encoding='utf-8') as f:
            cfg = json.load(f)
        if not isinstance(cfg.get('funds'), list):
            raise ValueError(f'本地权重配置缺少 funds 数组: {self.config_path}')
        return cfg

    def covered_codes(self) -> List[str]:
        return [str(f['code']).strip() for f in self.cfg['funds'] if f.get('code')]

    def fund_config(self, code: str) -> Optional[Dict[str, Any]]:
        for f in self.cfg['funds']:
            if str(f.get('code')).strip() == str(code).strip():
                return f
        return None

    def validate(self) -> Dict[str, Any]:
        """静态校验配置：权重和、symbol 合法性、仓位范围、陈旧天数。"""
        warnings: List[str] = []
        for f in self.cfg['funds']:
            code = str(f.get('code', ''))
            comps = f.get('components') or []
            if not comps:
                warnings.append(f'{code} 无 components')
                continue
            s = sum(float(c.get('weight') or 0) for c in comps)
            if abs(s - 100.0) > 0.5:
                warnings.append(f'{code} 权重和={s:.2f}，偏离 100')
            for c in comps:
                sym = str(c.get('symbol', ''))
                if not sym:
                    warnings.append(f'{code} 存在空 symbol')
            pos = float(f.get('position') or 0)
            if not (0 < pos <= 1.5):
                warnings.append(f'{code} position={pos} 超出合理范围')
            d = str(f.get('basket_date') or '')
            try:
                age = (date.today() - datetime.strptime(d, '%Y-%m-%d').date()).days
                if age > int(self.cfg.get('max_stale_days', 10)):
                    warnings.append(f'{code} 权重来源日 {d} 已陈旧 {age} 天，需更新配置')
            except ValueError:
                warnings.append(f'{code} basket_date 格式错误: {d}')
        return {'ok': not warnings, 'funds': len(self.cfg['funds']), 'warnings': warnings}

    # ---------- 独立表 ----------
    @staticmethod
    def ensure_table(conn) -> None:
        conn.execute(f"""
            CREATE TABLE IF NOT EXISTS {LOCAL_TABLE} (
                date TEXT NOT NULL,
                fund_code TEXT NOT NULL,
                underlying_symbol TEXT NOT NULL,
                weight REAL NOT NULL,
                source TEXT DEFAULT 'local',
                updated_at TEXT,
                PRIMARY KEY (date, fund_code, underlying_symbol)
            )
        """)
        conn.execute(f"CREATE INDEX IF NOT EXISTS idx_{LOCAL_TABLE}_code ON {LOCAL_TABLE}(fund_code, date)")
        conn.commit()

    def sync(self, sync_date: str, force: bool = False) -> Dict[str, Any]:
        """把配置权重按 sync_date 写入独立表（换代清理 + 幂等防刷）。"""
        rep = {'provider': self.name, 'date': sync_date, 'ok': False,
               'rows': 0, 'funds': 0, 'warnings': [], 'skipped': False}
        if self.db is None:
            rep['warnings'].append('未传 db，跳过入库（仅可做 dry-run）')
            return rep
        try:
            if not force and self.db.is_access_synced_today(sync_date, LOCAL_SYNC_KEY):
                rep.update(ok=True, skipped=True)
                return rep
        except Exception as e:
            rep['warnings'].append(f'防刷检查失败（继续同步）: {e}')

        v = self.validate()
        rep['warnings'].extend(v['warnings'])
        conn = self.db._get_conn()
        try:
            self.ensure_table(conn)
            src = str(self.cfg.get('source') or 'local')
            eff = str(self.cfg.get('effective_date') or sync_date)
            n = 0
            for f in self.cfg['funds']:
                code = str(f['code']).strip()
                comps = f.get('components') or []
                # 换代清理：先删该 (date, fund) 下的旧符号行，避免权重和 > 100%
                conn.execute(f"DELETE FROM {LOCAL_TABLE} WHERE date=? AND fund_code=?", (sync_date, code))
                for c in comps:
                    sym = str(c.get('symbol', '')).strip()
                    w = float(c.get('weight') or 0)
                    if not sym or w == 0:
                        continue
                    conn.execute(
                        f"INSERT OR REPLACE INTO {LOCAL_TABLE} "
                        "(date, fund_code, underlying_symbol, weight, source, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, (datetime('now','localtime')))",
                        (sync_date, code, sym, w, f'{src}|{eff}'),
                    )
                    n += 1
                if comps:
                    rep['funds'] += 1
            conn.commit()
            rep['rows'] = n
            self.db.mark_access_synced(sync_date, LOCAL_SYNC_KEY)
            rep['ok'] = True
        except Exception as e:
            rep['warnings'].append(f'入库失败: {e}')
            logger.exception(f'[LocalFactorProvider] sync 失败 {sync_date}')
        finally:
            try:
                conn.close()
            except Exception:
                pass
        return rep

    def get_components(self, conn, code: str) -> List[Dict[str, Any]]:
        """读最新一日本地权重（与 dynamic_valuation 读 fund_basket_weights 的口径一致）。"""
        try:
            rows = conn.execute(
                f"SELECT underlying_symbol, weight FROM {LOCAL_TABLE} "
                f"WHERE fund_code=? AND date=(SELECT MAX(date) FROM {LOCAL_TABLE} WHERE fund_code=?)",
                (code, code),
            ).fetchall()
        except Exception:
            return []
        return [{'symbol': r[0], 'weight': float(r[1])} for r in rows if r[1] is not None]

    def get_effective_position(self, code: str) -> Optional[float]:
        """解方程得到的「有效仓位」= fit.position × fit.beta_sum（没有 fit 块返回 None）。

        [2026-12-23 博主口径] 2026-04-22/04-28：把仓位也作为未知数一起解方程，
        估值时采用解方程结果而不是季报仓位（501018：0.94 × 0.9851 = 0.9260 < 季报 0.94）。
        权重已归一化到 100，乘上该有效仓位后各成分暴露 = 拟合暴露 β_i·position。
        """
        f = self.fund_config(code)
        if not f:
            return None
        fit = f.get('fit') or {}
        if not isinstance(fit, dict):
            return None
        try:
            eff = fit.get('effective_position')
            if eff is not None and float(eff) > 0:
                return float(eff)
            p = float(fit.get('position') or 0)
            b = float(fit.get('beta_sum') or 0)
        except (TypeError, ValueError):
            return None
        if p > 0 and b > 0:
            return round(p * b, 6)
        return None

    def build_api_data(self, sync_date: str) -> Dict[str, Any]:
        """产出 WoodyAPIService.process() 兼容结构（灰度期不入库老表，仅备切换用）。"""
        out: Dict[str, Any] = {}
        for f in self.cfg['funds']:
            code = str(f['code']).strip()
            sym = f"{'sh' if code.startswith('5') else 'sz'}{code}"
            pos = float(f.get('position') or 1.0) * 100.0
            sh = {str(c['symbol']): {'ratio': float(c['weight'])}
                  for c in (f.get('components') or []) if c.get('symbol')}
            out[sym] = {
                'position': pos,
                'date': str(f.get('basket_date') or sync_date),
                'symbol_hedge': sh,
            }
        return out


_PROVIDERS = {'local': LocalFactorProvider}


def get_provider(name: str, db=None) -> FactorProvider:
    """provider 注册表：后续新增来源只需实现 FactorProvider 并在此登记。"""
    cls = _PROVIDERS.get(name)
    if cls is None:
        raise KeyError(f'未知因子 provider: {name}（已注册: {sorted(_PROVIDERS)}）')
    return cls(db=db)
