<!--
  [AI-2026-11-28] 「持仓穿透」统一入口页（原「原油穿透」扩建）
  - 一张表覆盖所有季报持仓法基金：三原油(oil) + 164824 工银印度(india)，按 holding_kind 区分。
  - 基金种类来源：DB unified_fund_list.holding_kind（DB 权威，dashboard 行带出）。
  - 行数据：现价/涨跌幅/NAV/净值日期 = 主看板同源（原油 category=黄金原油，印度 category=QDII欧美）。
  - 持仓估值（2026-11-28 统一）：全部走 getFundHoldingRealtime，后端按 holding_kind 分支
      · 原油(oil)   = CL 多合约首合约 {hrv, base_nav}
      · 印度(india) = GIFT Nifty 单一 HRV {hrv, base_nav}（无合约切换）
    🔴 绝不用主看板 static_val（woody 口径）冒充持仓静态估值。
  - 点行统一进 /holding-analysis（三原油 + 164824 共用同一季报持仓分析组件）。
  - SUPREME 铁律：任何字段缺失显示 --，严禁用 0/最近值兜底。
-->
<template>
  <div class="oil-page">
    <n-card :bordered="false" class="main-card" content-style="padding: 0;">
      <div class="page-header">
        <h1 class="page-title">持仓穿透</h1>
        <p class="page-subtitle">
          季报持仓口径（与主看板标准估值口径不同）· 三只原油 LOF + 164824 工银印度 ·
          按基金种类区分估值来源 · 点击行查看季报持仓分析
        </p>
      </div>

      <n-data-table
        :columns="columns"
        :data="rows"
        :loading="loading"
        :row-props="rowProps"
        size="small"
        bordered
      />
    </n-card>
  </div>
</template>

<script setup lang="ts">
// [AI-2026-11-28] 原「原油穿透」扩建为「持仓穿透」统一入口：加基金种类列 + 164824 行
import { ref, h, onMounted, onUnmounted } from 'vue'
import { useRouter } from 'vue-router'
import { NCard, NDataTable, NText, NTag } from 'naive-ui'
import type { DataTableColumns } from 'naive-ui'
import {
  getDashboard, getFundHoldingRealtime
} from '../api/fundApi'
import {
  formatPrice, formatValuation, formatPercent, formatPremium,
  priceColor, shortDate, cleanFundName
} from '../utils'

const router = useRouter()

// 固定顺序：501018 → 160723 → 161129 → 164824（东哥口径，原油前三不动，印度追加）
const OIL_FUNDS = ['501018', '160723', '161129']
const INDIA_FUND = '164824'
const ORDER = [...OIL_FUNDS, INDIA_FUND]

type DashboardRow = {
  fund_code: string
  fund_name: string
  category?: string
  holding_kind?: string
  price?: number | null
  realtime_price?: number | null
  prev_close?: number | null
  price_change?: number | null
  nav?: number | null
  nav_date?: string | null
}

// 持仓口径：hrv=实时估值，base_nav=T-1静态估值（原油=holding，印度=自研HSV/HRV）
type HoldingData = { hrv: number | null; base_nav: number | null }

const rows = ref<DashboardRow[]>([])
const holdingMap = ref<Record<string, HoldingData>>({})
const loading = ref(false)

const kindOf = (row: DashboardRow): string =>
  row.holding_kind || (row.fund_code === INDIA_FUND ? 'india' : 'oil')

// [SUPREME] 现价口径与主看板一致：盘中取 realtime_price，缺失/<=0 退回收盘价 price
const curPrice = (row: DashboardRow): number | null => {
  const rp = row?.realtime_price
  if (rp && rp > 0) return rp
  const p = row?.price
  if (p && p > 0) return p
  return null
}

// ---- 行数据轮询（约 5s）：原油 category + 印度 category 各取一次 ----
let rowTimer: ReturnType<typeof setInterval> | null = null
const fetchRows = async () => {
  try {
    const [oilRes, indiaRes] = await Promise.all([
      getDashboard({ category: '黄金原油' }),
      getDashboard({ category: 'QDII欧美' })
    ])
    const oilList: DashboardRow[] = oilRes?.data?.data || []
    const indiaList: DashboardRow[] = indiaRes?.data?.data || []
    const pick = (code: string) =>
      oilList.find((r) => r.fund_code === code) || indiaList.find((r) => r.fund_code === code)
    rows.value = ORDER
      .map((code) => pick(code))
      .filter((r): r is DashboardRow => r != null)
  } catch (e) {
    console.error('获取持仓穿透看板数据失败', e)
  }
}

// ---- 持仓口径轮询（约 20s）----
// [2026-11-28 东哥定] 原油/印度统一走 getFundHoldingRealtime（后端按 holding_kind 分支）：
//   原油 → contracts 取首合约；印度 → 顶层 hrv/base_nav（GIFT Nifty 口径）。不再用自研 india API。
let holdingTimer: ReturnType<typeof setInterval> | null = null
const fetchHoldings = async () => {
  await Promise.all(ORDER.map(async (code) => {
    try {
      const res: any = await getFundHoldingRealtime(code)
      const d = res?.data?.data
      if (!d) return
      if (d.contracts) {
        // 原油：多合约，取首个
        const keys = Object.keys(d.contracts)
        const c = keys.length > 0 ? d.contracts[keys[0]] : null
        holdingMap.value[code] = { hrv: c?.hrv ?? null, base_nav: c?.base_nav ?? null }
      } else if (d.valuation_kind === 'india') {
        // 印度：单一 HRV（GIFT Nifty），顶层字段
        holdingMap.value[code] = { hrv: d.hrv ?? null, base_nav: d.base_nav ?? null }
      }
    } catch (e) { /* 请求失败保留上次成功值，不清除、不兜底 */ }
  }))
}

onMounted(() => {
  loading.value = true
  fetchRows().finally(() => { loading.value = false })
  fetchHoldings()
  rowTimer = setInterval(fetchRows, 5000)
  holdingTimer = setInterval(fetchHoldings, 20000)
})
onUnmounted(() => {
  if (rowTimer) clearInterval(rowTimer)
  if (holdingTimer) clearInterval(holdingTimer)
})

// ---- 表格列：原油列原样保留，新增「基金种类」列 ----
const columns: DataTableColumns<DashboardRow> = [
  {
    title: '代码', key: 'fund_code', width: 65, align: 'center',
    render(row) { return h(NText, { code: true, class: 'code-cell' }, { default: () => row.fund_code || '-' }) }
  },
  {
    title: '名称', key: 'fund_name', width: 130, align: 'left', ellipsis: { tooltip: true },
    render(row) { return h('span', {}, cleanFundName(row.fund_name)) }
  },
  {
    // [AI-2026-11-28] 新增：基金种类（DB unified_fund_list.holding_kind），供按种类路由/区分估值来源
    title: '基金种类', key: 'holding_kind', width: 84, align: 'center',
    render(row) {
      const k = kindOf(row)
      const label = k === 'oil' ? '原油' : k === 'india' ? '印度' : (k || '--')
      const type = k === 'oil' ? 'info' : k === 'india' ? 'warning' : 'default'
      return h(NTag, { size: 'small', type, bordered: false }, { default: () => label })
    }
  },
  {
    title: '现价', key: 'price', width: 62, align: 'center',
    render(row) {
      const p = curPrice(row)
      return h('span', { class: 'num-cell' }, p == null ? '--' : formatPrice(p))
    }
  },
  {
    title: '涨跌幅', key: 'price_change', width: 66, align: 'center',
    render(row) {
      const cp = curPrice(row)
      const chg = row.prev_close && cp != null ? (cp - row.prev_close) / row.prev_close * 100 : row.price_change
      if (chg == null || (chg === 0 && cp == null)) return '-'
      return h('span', { class: 'num-cell strong', style: { color: priceColor(chg) } }, formatPercent(chg, 2))
    }
  },
  {
    title: () => h('div', { class: 'col-title-wrapper' }, [
      h('div', { style: 'font-size: 12px; font-weight: bold;' }, '持仓实时估值')
    ]),
    key: 'rt_val_display', width: 100, align: 'center',
    render(row) {
      const nav = holdingMap.value[row.fund_code]?.hrv
      return nav == null
        ? h('span', { class: 'num-cell strong' }, '--')
        : h('span', { class: 'num-cell strong' }, formatValuation(nav))
    }
  },
  {
    title: '实时溢价', key: 'rt_premium', width: 80, align: 'center',
    render(row) {
      const nav = holdingMap.value[row.fund_code]?.hrv
      const p = curPrice(row)
      if (nav == null || p == null) return h('span', { class: 'num-cell muted' }, '--')
      const pct = (p / nav - 1) * 100
      return h('span', { class: 'num-cell strong compact', style: { color: priceColor(pct) } }, formatPremium(pct))
    }
  },
  {
    title: 'T-2净值', key: 'nav', width: 66, align: 'center',
    render(row) { return h('span', { class: 'num-cell muted' }, formatValuation(row.nav ?? null)) }
  },
  {
    title: '净值日期', key: 'nav_date', width: 60, align: 'center',
    render(row) { return h(NText, { depth: 3, class: 'date-cell' }, { default: () => shortDate(row.nav_date || '') }) }
  },
  {
    title: () => h('div', { class: 'col-title-wrapper' }, [
      h('div', { style: 'font-size: 12px; font-weight: bold;' }, 'T-1持仓静态估值')
    ]),
    key: 'static_val_display', width: 118, align: 'center',
    render(row) {
      const nav = holdingMap.value[row.fund_code]?.base_nav
      return nav == null
        ? h('span', { class: 'num-cell strong' }, '--')
        : h('span', { class: 'num-cell strong' }, formatValuation(nav))
    }
  },
  {
    title: 'T-1估值溢价', key: 'static_premium', width: 92, align: 'center',
    render(row) {
      const nav = holdingMap.value[row.fund_code]?.base_nav
      const p = curPrice(row)
      if (nav == null || p == null) return h('span', { class: 'num-cell muted' }, '--')
      const pct = (p / nav - 1) * 100
      return h('span', { class: 'num-cell compact', style: { color: priceColor(pct) } }, formatPremium(pct))
    }
  }
]

// 行点击 → 统一进 HoldingAnalysis 季报持仓分析页（读 query.code/name）
const rowProps = (row: DashboardRow) => ({
  onClick: () => {
    // [AI-2026-11-28 东哥定] 三原油 + 164824 统一进同一「季报持仓分析」页；HRV/HSV 差异后续再接。
    router.push({
      path: '/holding-analysis',
      query: { code: row.fund_code, name: row.fund_name }
    })
  },
  style: 'cursor: pointer'
})
</script>

<style scoped>
.oil-page { padding: 12px; display: flex; flex-direction: column; gap: 12px; }
.page-header { padding: 4px 12px 8px; }
.page-title { font-size: 18px; font-weight: 800; color: #1f2937; margin: 0; }
.page-subtitle { font-size: 12px; color: #64748b; margin: 2px 0 0; }
.main-card {
  border-radius: 8px; background-color: #fff; border: 1px solid #e5edf7;
  box-shadow: 0 2px 10px rgba(15, 23, 42, 0.05); overflow: hidden;
  width: 100%; max-width: 100%; box-sizing: border-box;
}
.code-cell { font-family: var(--co-font-mono); font-size: 12px; font-weight: 700; color: #1f2937; }
.date-cell { font-size: 11px; color: #64748b; }
.num-cell { font-family: var(--co-font-sans); font-size: 13px; font-variant-numeric: tabular-nums; color: #1f2937; }
.num-cell.strong { font-weight: 750; }
.num-cell.muted { color: #64748b; }
.num-cell.compact { font-size: 12px; }
:deep(.n-data-table-th) {
  background-color: #edf3fb !important; color: #33629c !important; font-size: 12px;
  font-weight: 800 !important; border-bottom: 1px solid #dfe8f4 !important; text-align: center !important;
}
:deep(.n-data-table-th__title-container) {
  display: inline-flex !important; align-items: center !important;
  justify-content: center !important; width: 100% !important;
}
</style>
