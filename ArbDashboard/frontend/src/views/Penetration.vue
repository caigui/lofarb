<template>
  <div class="pen-page">
    <!-- 顶部栏 -->
    <div class="pen-header">
      <div class="pen-header-left">
        <button class="back-btn" @click="router.back()">← 返回季报持仓分析</button>
        <h1 class="pen-title">底层资产穿透分析</h1>
        <span class="pen-tag">{{ fundCode }}</span>
      </div>
      <div class="pen-periods">
        <span class="pen-periods-label">报告期:</span>
        <button
          v-for="p in periods"
          :key="p"
          class="period-btn"
          :class="{ active: currentPeriod === p }"
          @click="switchPeriod(p)"
        >{{ p }}</button>
      </div>
    </div>

    <!-- 加载 / 错误 -->
    <div v-if="loading" class="pen-state">加载中...</div>
    <div v-else-if="error" class="pen-state error">{{ error }}</div>

    <div v-if="!isLatest" class="pen-banner">
      <strong>{{ currentPeriod }} 是历史报告期</strong>：合约腿只有「当期快照」，与历史报告期没有对应关系，
      所以历史期<strong>不做穿透</strong>、只列 ETF 层。要看合约请切到最新期
      <a href="#" @click.prevent="switchPeriod(latestPeriod)">{{ latestPeriod }}</a>。
    </div>

    <template v-else-if="holdings.length > 0">
      <!-- 指标卡片 -->
      <div class="metrics-row">
        <div class="metric-card">
          <div class="metric-value metric-blue">{{ fmt(summary.etf_coverage_pct) }}%</div>
          <div class="metric-label">季报产品覆盖</div>
        </div>
        <div class="metric-card">
          <div class="metric-value metric-orange">{{ fmt(summary.total_penetrated_pct) }}%</div>
          <div class="metric-label">已穿透至期货</div>
        </div>
        <div class="metric-card">
          <div class="metric-value metric-green">{{ fmt(variety('WTI')) }}%</div>
          <div class="metric-label">WTI (CL) 敞口</div>
        </div>
        <div class="metric-card">
          <div class="metric-value metric-purple">{{ fmt(variety('Brent')) }}%</div>
          <div class="metric-label">Brent (B) 敞口</div>
        </div>
      </div>

      <!-- 穿透规则说明（数据来自 DB，不再手写） -->
      <div class="section">
        <div class="section-title">穿透规则说明（当期 · 来自 etf_contract_exposure）</div>
        <table>
          <thead>
            <tr>
              <th>底层 ETF/ETC</th>
              <th>品种</th>
              <th>名义敞口倍数</th>
              <th>当期合约</th>
              <th>结构</th>
            </tr>
          </thead>
          <tbody>
            <tr v-for="(r, i) in etfRules" :key="i">
              <td><strong>{{ r.etf }}</strong></td>
              <td>{{ r.variety }}</td>
              <td>
                <span class="badge" :class="r.futures_ratio >= 1 ? 'badge-wti' : 'badge-brent'">
                  {{ fmt4(r.futures_ratio) }}
                </span>
              </td>
              <td>
                <code>{{ r.display_code || r.month }}</code>
                <span v-if="r.month_label" class="ym-sub">（{{ r.month_label }}）</span>
              </td>
              <td class="cell-structure">{{ r.structure }}</td>
            </tr>
          </tbody>
        </table>
        <div class="explanation">
          <strong>核心逻辑：</strong>
          <code>某腿占基金净值% = 季报权重%(占净值) × 名义敞口倍数 × 该腿在 ETF 内占比</code><br>
          🔴 分母是<strong>基金净值</strong>，不是「合同金额 + 资产」——把合同金额当资产加进分母，
          敞口会被自己稀释（USO 曾因此算成 43.86%，真实 ≈105%）。<br>
          名义敞口倍数 = 期货 + 互换的<strong>名义金额 ÷ 净资产</strong>；季报权重之外的部分是现金，天然不可穿透。
        </div>
      </div>

      <!-- 完整映射明细 -->
      <div class="section">
        <div class="section-title">从季报产品到期货合约的完整映射（{{ currentPeriod }} 季报 × 当期合约）</div>
        <div style="overflow-x: auto;">
          <table class="detail-table">
            <thead>
              <tr>
                <th>季报产品</th>
                <th>季报权重</th>
                <th>名义敞口倍数</th>
                <th>合约</th>
                <th>合约年月</th>
                <th>ETF 内占比</th>
                <th>最终占比</th>
                <th>品种</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="(row, i) in rows" :key="i">
                <td><strong>{{ row.product }}</strong></td>
                <td>{{ fmt(row.etf_weight_pct) }}%</td>
                <td>{{ fmt4(row.futures_ratio) }}</td>
                <td><code>{{ row.display_code }}</code></td>
                <td>
                  {{ row.contract_ym || row.contract_month }}
                  <span v-if="row.month_label" class="ym-sub">（{{ row.month_label }}）</span>
                </td>
                <td>{{ fmt(row.inner_ratio * 100) }}%</td>
                <td><strong>{{ fmt(row.final_pct) }}%</strong></td>
                <td>
                  <span class="badge" :class="row.variety === 'WTI' ? 'badge-wti' : 'badge-brent'">
                    {{ row.variety }}
                  </span>
                </td>
              </tr>
              <tr class="summary-row">
                <td colspan="6" style="text-align: right;">WTI 小计</td>
                <td>{{ fmt(variety('WTI')) }}%</td>
                <td>-</td>
              </tr>
              <tr class="summary-row">
                <td colspan="6" style="text-align: right;">Brent 小计</td>
                <td>{{ fmt(variety('Brent')) }}%</td>
                <td>-</td>
              </tr>
              <tr class="summary-row total-row">
                <td colspan="6" style="text-align: right;"><strong>合计（占基金净值）</strong></td>
                <td><strong>{{ fmt(summary.total_penetrated_pct) }}%</strong></td>
                <td>-</td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <!-- 按到期月份统计（WTI / Brent + CL 对冲折算） -->
      <div class="section">
        <div class="section-title">按到期月份统计（Brent 折算同月份 CL，用于对冲）</div>
        <div style="overflow-x: auto;">
          <table class="detail-table">
            <thead>
              <tr>
                <th>到期月份</th>
                <th>CL 合约</th>
                <th>WTI 占比</th>
                <th>Brent 合约</th>
                <th>Brent 占比</th>
                <th>覆盖说明</th>
                <th>合计占比</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="m in byMonth" :key="m.ym">
                <td><strong>{{ m.ym }}</strong></td>
                <td><code>{{ m.cl }}</code></td>
                <td>{{ m.wti ? fmt(m.wti) + '%' : '—' }}</td>
                <td><code v-if="m.brent">{{ m.brent_code }}</code><span v-else>—</span></td>
                <td>{{ m.brent ? fmt(m.brent) + '%' : '—' }}</td>
                <td>
                  <span v-if="m.wti">WTI {{ Number(m.ym.slice(5, 7)) }} 月</span>
                  <span v-if="m.wti && m.brent"> + </span>
                  <span v-if="m.brent">Brent {{ Number(m.ym.slice(5, 7)) }} 月</span>
                </td>
                <td><strong>{{ fmt(m.wti + m.brent) }}%</strong></td>
              </tr>
              <tr class="summary-row total-row">
                <td><strong>小计</strong></td>
                <td></td>
                <td class="subtotal-cell">{{ fmt(variety('WTI')) }}%</td>
                <td></td>
                <td class="subtotal-cell">{{ fmt(variety('Brent')) }}%</td>
                <td></td>
                <td class="subtotal-cell"><strong>{{ fmt(summary.total_penetrated_pct) }}%</strong></td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>

      <!-- 关键发现 -->
      <div class="section">
        <div class="section-title">关键发现</div>
        <ul class="findings">
          <li v-for="(f, i) in keyFindings" :key="i" v-html="f"></li>
        </ul>
      </div>

      <!-- 未穿透 / 待补 -->
      <div v-if="warnings.length" class="section">
        <div class="section-title">未穿透 / 待补</div>
        <ul class="findings">
          <li v-for="(w, i) in warnings" :key="i">{{ w }}</li>
        </ul>
      </div>
    </template>

    <!-- 历史期：只列 ETF 层 -->
    <template v-else-if="holdings.length > 0">
      <div class="section">
        <div class="section-title">{{ currentPeriod }} 季报 ETF 层（历史期不穿透）</div>
        <div style="overflow-x: auto;">
          <table class="detail-table">
            <thead>
              <tr>
                <th>底层产品</th>
                <th>名称</th>
                <th>类型 / 地区</th>
                <th>季报权重</th>
              </tr>
            </thead>
            <tbody>
              <tr v-for="(h, i) in holdings" :key="i">
                <td><strong>{{ h.symbol }}</strong></td>
                <td>{{ h.name }}</td>
                <td>{{ h.type }} / {{ h.region }}</td>
                <td>{{ fmt(h.weight_pct) }}%</td>
              </tr>
              <tr class="summary-row total-row">
                <td colspan="3" style="text-align: right;"><strong>季报产品覆盖</strong></td>
                <td><strong>{{ fmt(summary.etf_coverage_pct) }}%</strong></td>
              </tr>
            </tbody>
          </table>
        </div>
      </div>
    </template>

    <div v-else class="pen-state">暂无穿透数据</div>
  </div>
</template>

<script setup lang="ts">
import { ref, computed, onMounted } from 'vue'
import { useRoute, useRouter } from 'vue-router'

const route = useRoute()
const router = useRouter()

const fundCode = ref<string>(
  (route.query.fund_code as string) || (route.query.fundCode as string) || '160723'
)
const currentPeriod = ref<string>((route.query.period as string) || '')
const periods = ref<string[]>([])

const loading = ref(false)
const error = ref('')
const rows = ref<any[]>([])        // 合约腿（当期才有）
const holdings = ref<any[]>([])    // 季报 ETF 层（历史期也有）
const etfRules = ref<any[]>([])    // 当期每个 ETF 的倍数/腿（替代原手写 ruleRows）
const warnings = ref<string[]>([])
const summary = ref<any>({})
const isLatest = ref(true)
const latestPeriod = ref('')

function fmt(v: any): string {
  return typeof v === 'number' ? v.toFixed(2) : (Number(v) || 0).toFixed(2)
}
function fmt4(v: any): string {
  return typeof v === 'number' ? v.toFixed(4) : (Number(v) || 0).toFixed(4)
}

/** 品种小计（后端 summary.by_variety 为准，前端不再自行累加） */
function variety(name: string): number {
  return Number(summary.value?.by_variety?.[name]) || 0
}

/** 按到期月份：后端 summary.by_month 已是程序聚合，前端只排个序 */
const byMonth = computed(() =>
  Object.values(summary.value?.by_month || {}).sort((a: any, b: any) =>
    String(a.ym).localeCompare(String(b.ym))
  )
)

/** 关键发现：全部由后端 summary 推导，前端不再自己解析合约码 */
const keyFindings = computed(() => {
  const out: string[] = []
  const total = Number(summary.value.total_penetrated_pct) || 0
  const list = byMonth.value as any[]
  if (list.length > 0) {
    const t = list.reduce((a: any, b: any) => ((b.wti + b.brent) > (a.wti + a.brent) ? b : a))
    const tv = t.wti + t.brent
    out.push(
      `<strong>${t.ym} 是主战场</strong>：${tv.toFixed(2)}%，占穿透部分的 ${total ? ((tv / total) * 100).toFixed(1) : '0'}%`
    )
  }
  const w = variety('WTI')
  const b = variety('Brent')
  if (w + b > 0) {
    out.push(
      `<strong>品种结构</strong>：WTI ${w.toFixed(2)}% / Brent ${b.toFixed(2)}%，WTI 占穿透部分 ${((w / (w + b)) * 100).toFixed(1)}%`
    )
  }
  const cover = Number(summary.value.etf_coverage_pct) || 0
  out.push(
    `<strong>未穿透 ${(100 - total).toFixed(2)}%</strong>：其中现金类 ${Math.max(0, 100 - cover).toFixed(2)}%，` +
    `其余为无公开合约腿的底层（见下方「未穿透 / 待补」）`
  )
  return out
})

/** 报告期从持仓接口动态获取，避免写死后访问不存在的期间 */
async function fetchPeriods() {
  try {
    const resp = await fetch(`/api/fund/${fundCode.value}/holding-periods`)
    if (!resp.ok) return
    const data = await resp.json()
    const list: any[] = (data?.data || data?.periods || [])
      .map((x: any) => x.period || x)
      .filter((x: any) => typeof x === 'string' && /Q[1-4]$/.test(x))
    periods.value = list
    const want = (route.query.period as string) || ''
    currentPeriod.value = list.includes(want) ? want : list[0] || ''
  } catch (e) {
    console.error('[Penetration] 报告期加载失败:', e)
    currentPeriod.value = currentPeriod.value || '2026Q2'
  }
}

async function fetchData() {
  if (!currentPeriod.value) return
  loading.value = true
  error.value = ''
  try {
    const resp = await fetch(`/api/penetration/${fundCode.value}/${currentPeriod.value}`)
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`)
    const data = await resp.json()
    const payload = data?.data || data

    rows.value = payload.penetrated || []
    holdings.value = payload.holdings || []
    etfRules.value = payload.etf_rules || []
    warnings.value = payload.warnings || []
    isLatest.value = payload.is_latest !== false
    latestPeriod.value = payload.latest_period || payload.period || ''
    summary.value = payload.summary || {}
    // 后端已按 DB 回填 periods（含无持仓的期），以它为准更稳
    if (Array.isArray(payload.periods) && payload.periods.length && !periods.value.length) {
      periods.value = payload.periods
    }
  } catch (e: any) {
    error.value = e?.message || '加载失败'
  } finally {
    loading.value = false
  }
}

function switchPeriod(p: string) {
  if (p === currentPeriod.value) return
  currentPeriod.value = p
  fetchData()
}

// 图表已按东哥要求移除，改为「期货合约分布（按年月聚合）」「品种敞口对比」两张程序计算的聚合表

onMounted(async () => {
  await fetchPeriods()
  await fetchData()
})
</script>

<style scoped>
.pen-page {
  padding: 16px;
  color: #1f2328;
  /* [AI-2026-10-12 重做 字体统一token] 系统默认旧栈（缺 CJK 字体）→ var(--co-font-sans) */
  font-family: var(--co-font-sans);
  line-height: 1.6;
}

/* 顶部栏 */
.pen-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 12px;
  margin-bottom: 24px;
  padding-bottom: 16px;
  border-bottom: 1px solid #d0d7de;
}
.pen-header-left {
  display: flex;
  align-items: center;
  gap: 12px;
}
.back-btn {
  background: transparent;
  border: none;
  color: #0969da;
  font-size: 14px;
  cursor: pointer;
  padding: 4px 6px;
  border-radius: 6px;
}
.back-btn:hover {
  background: #ddf4ff;
}
.pen-title {
  font-size: 20px;
  font-weight: 600;
  margin: 0;
  color: #1f2328;
}
.pen-tag {
  display: inline-block;
  padding: 2px 10px;
  border-radius: 12px;
  font-size: 12px;
  background: #ddf4ff;
  color: #0969da;
  border: 1px solid rgba(9, 105, 218, 0.2);
}
.pen-periods {
  display: flex;
  align-items: center;
  gap: 8px;
}
.pen-periods-label {
  font-size: 12px;
  color: #656d76;
}
.period-btn {
  padding: 4px 12px;
  font-size: 13px;
  border: 1px solid #d0d7de;
  background: #ffffff;
  color: #1f2328;
  border-radius: 6px;
  cursor: pointer;
}
.period-btn:hover {
  background: #f6f8fa;
}
.period-btn.active {
  background: #0969da;
  border-color: #0969da;
  color: #ffffff;
  font-weight: 500;
}

.pen-state {
  text-align: center;
  padding: 60px;
  color: #656d76;
  font-size: 14px;
}
.pen-state.error {
  color: #cf222e;
}

/* 指标卡片 */
.metrics-row {
  display: grid;
  grid-template-columns: repeat(4, 1fr);
  gap: 16px;
  margin-bottom: 24px;
}
.metric-card {
  background: #ffffff;
  border: 1px solid #d0d7de;
  border-radius: 8px;
  padding: 20px;
  text-align: center;
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.05);
}
.metric-value {
  font-size: 30px;
  font-weight: 700;
  margin-bottom: 4px;
}
.metric-label {
  font-size: 13px;
  color: #656d76;
}
.metric-blue { color: #0969da; }
.metric-green { color: #1a7f37; }
.metric-orange { color: #9a6700; }
.metric-purple { color: #8250df; }

/* 区块 */
.section {
  background: #ffffff;
  border: 1px solid #d0d7de;
  border-radius: 8px;
  padding: 24px;
  margin-bottom: 24px;
  box-shadow: 0 1px 3px rgba(0, 0, 0, 0.05);
}
.section-title {
  font-size: 16px;
  font-weight: 600;
  margin-bottom: 20px;
  color: #1f2328;
  display: flex;
  align-items: center;
  gap: 8px;
}
.section-title::before {
  content: '';
  width: 4px;
  height: 16px;
  background: #0969da;
  border-radius: 2px;
}

/* 表格 */
table {
  width: 100%;
  border-collapse: collapse;
  font-size: 14px;
}
th,
td {
  padding: 10px 14px;
  text-align: left;
  border-bottom: 1px solid #eaeef2;
  white-space: nowrap;
}
th {
  /* [AI-2026-10-12 重做 表头统一蓝底/文字] 背景 #f6f8fa→#edf3fb、文字 #656d76→#33629c（padding 10px 14px 不动） */
  background: #edf3fb;
  color: #33629c;
  font-weight: 600;
  font-size: 12px;
  letter-spacing: 0.5px;
}
tbody tr:hover {
  background: #f6f8fa;
}
.detail-table td:nth-child(6),
.detail-table th:nth-child(6) {
  white-space: nowrap;
}
.summary-row {
  background: #f6f8fa;
  font-weight: 600;
}
.total-row {
  background: #ddf4ff;
}
.subtotal-cell {
  color: #0969da;
}

.ym-sub {
  color: #656d76;
  font-size: 12px;
  margin-left: 2px;
}

/* 徽标 */
.badge {
  display: inline-block;
  padding: 2px 10px;
  border-radius: 12px;
  font-size: 12px;
  font-weight: 500;
}
.badge-wti {
  background: rgba(9, 105, 218, 0.1);
  color: #0969da;
  border: 1px solid rgba(9, 105, 218, 0.2);
}
.badge-brent {
  background: rgba(26, 127, 55, 0.1);
  color: #1a7f37;
  border: 1px solid rgba(26, 127, 55, 0.2);
}

/* 说明块 */
.explanation {
  background: #fff8c5;
  border-left: 3px solid #9a6700;
  padding: 16px;
  margin-top: 16px;
  border-radius: 0 8px 8px 0;
  font-size: 14px;
  color: #656d76;
}
code {
  background: #f6f8fa;
  padding: 2px 6px;
  border-radius: 4px;
  /* [AI-2026-10-12 重做 字体统一token] Consolas/monospace 旧栈 → var(--co-font-mono) */
  font-family: var(--co-font-mono);
  font-size: 13px;
  color: #9a6700;
  border: 1px solid #d0d7de;
}

.findings {
  padding-left: 20px;
  color: #656d76;
  line-height: 2;
}
.findings :deep(strong) {
  color: #1f2328;
}

/* [AI-2026-11-24] 历史期提示条 */
.pen-banner {
  margin: 0 0 16px;
  padding: 12px 14px;
  border-radius: 8px;
  background: #fff8c5;
  border: 1px solid rgba(212, 167, 44, 0.4);
  color: #7d4e00;
  line-height: 1.7;
}
.pen-banner a {
  color: #0969da;
  font-weight: 600;
}

/* 结构说明列：长文本收窄，避免把表格撑爆 */
.cell-structure {
  max-width: 420px;
  color: #656d76;
  font-size: 12px;
  line-height: 1.5;
}

@media (max-width: 900px) {
  .metrics-row {
    grid-template-columns: repeat(2, 1fr);
  }
}
</style>
