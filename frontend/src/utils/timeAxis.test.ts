/**
 * timeAxis 单元测试（Task 3.2 / REQ-D1 / REQ-D2）
 *
 * 说明：frontend/package.json 当前未配置测试运行器（无 vitest/jest），
 * 本文件使用内置轻量断言，不依赖任何测试框架，保证：
 * - `npm run build`（tsc）编译通过；因无页面引用，不会进入 vite 构建产物
 * - 可用任意 TS 执行器运行，例如：
 *   npx esbuild src/utils/timeAxis.test.ts --bundle --format=esm --platform=node --outfile=%TEMP%\timeAxis.test.mjs
 *   node %TEMP%\timeAxis.test.mjs
 *   全部通过时打印统计并以 0 退出；存在失败时抛错（非 0 退出）。
 */
import dayjs from 'dayjs'
import { parseStep, stepToSeconds, buildTimeAxis, amplifyStep, formatTimeLabel, smartStep, nearestIndexInSorted } from './timeAxis'

let passed = 0
const failures: string[] = []

function assertEqual(actual: unknown, expected: unknown, name: string): void {
  const a = JSON.stringify(actual)
  const e = JSON.stringify(expected)
  if (a === e) {
    passed++
  } else {
    failures.push(`${name}: expected ${e}, got ${a}`)
  }
}

function assertTrue(condition: boolean, name: string, detail = ''): void {
  if (condition) {
    passed++
  } else {
    failures.push(detail ? `${name}: ${detail}` : name)
  }
}

function assertThrows(fn: () => void, name: string): void {
  try {
    fn()
    failures.push(`${name}: expected to throw, but returned normally`)
  } catch {
    passed++
  }
}

// ============================================================
// parseStep：四单位
// ============================================================
const stepS = parseStep('30s')
assertEqual(stepS.value, 30, "parseStep('30s').value")
assertEqual(stepS.unit, 'second', "parseStep('30s').unit")

const stepM = parseStep('5m')
assertEqual(stepM.value, 5, "parseStep('5m').value")
assertEqual(stepM.unit, 'minute', "parseStep('5m').unit")

const stepH = parseStep('2h')
assertEqual(stepH.value, 2, "parseStep('2h').value")
assertEqual(stepH.unit, 'hour', "parseStep('2h').unit")

const stepD = parseStep('1d')
assertEqual(stepD.value, 1, "parseStep('1d').value")
assertEqual(stepD.unit, 'day', "parseStep('1d').unit")

// ============================================================
// parseStep：非法输入
// ============================================================
assertThrows(() => parseStep(''), "parseStep('') throws")
assertThrows(() => parseStep('60'), "parseStep('60') 缺单位 throws")
assertThrows(() => parseStep('1x'), "parseStep('1x') 未知单位 throws")
assertThrows(() => parseStep('h'), "parseStep('h') 无数值 throws")
assertThrows(() => parseStep('-1m'), "parseStep('-1m') 负数 throws")
assertThrows(() => parseStep('1.5h'), "parseStep('1.5h') 小数 throws")
assertThrows(() => parseStep('0m'), "parseStep('0m') 零值 throws")
assertThrows(() => parseStep('1H'), "parseStep('1H') 大写不允许（与后端白名单一致）")
assertThrows(() => parseStep('1 m'), "parseStep('1 m') 含空格 throws")

// ============================================================
// stepToSeconds
// ============================================================
assertEqual(stepToSeconds('1h'), 3600, "stepToSeconds('1h') = 3600")
assertEqual(stepToSeconds('30m'), 1800, "stepToSeconds('30m') = 1800")

// ============================================================
// buildTimeAxis：规格点数（REQ-D1 验收：30d/'1h'=720；7d/'30m'=336）
// ============================================================
const start = 1733500000
const end30d = start + 30 * 24 * 3600
const axis30d = buildTimeAxis(start, end30d, '1h', { format: u => String(u) })
assertEqual(axis30d.length, 720, "buildTimeAxis 30d/'1h' = 720 点")
assertEqual(axis30d[0], String(start), '起点包含')
assertEqual(axis30d[719], String(start + 719 * 3600), '末点 = start + 719*step')

const end7d = start + 7 * 24 * 3600
assertEqual(buildTimeAxis(start, end7d, '30m', { format: u => String(u) }).length, 336, "buildTimeAxis 7d/'30m' = 336 点")

// 默认格式化（无 format）：按 ≥24h 规则
const axisDefault = buildTimeAxis(start, end30d, '1h')
assertEqual(axisDefault[0], formatTimeLabel(start, 720), '默认格式 ≥24h → MM-DD HH:mm')
assertEqual(axisDefault.length, 720, '默认格式不改变点数')

// 非对齐范围：步进不超过 end（ceil 口径）
assertEqual(buildTimeAxis(0, 100, '30s', { format: u => String(u) }), ['0', '30', '60', '90'], '非对齐范围步进不超过 end')

// start === end 退化为单点
assertEqual(buildTimeAxis(start, start, '1m', { format: u => String(u) }), [String(start)], 'start===end 单点')

// 倒置范围抛错
assertThrows(() => buildTimeAxis(end30d, start, '1h'), 'end < start 抛错')

// ============================================================
// 超限自动放大：30d/'1m' 原始 43200 点 > 2000
// ×2 递进：60→120→240→480→960→1920(32m)，43200/32 = 1350 ≤ 2000
// ============================================================
const axisAmplified = buildTimeAxis(start, end30d, '1m', { format: u => String(u) })
assertTrue(axisAmplified.length <= 2000, "30d/'1m' 超限自动放大后 ≤ 2000", `实际 ${axisAmplified.length} 点`)
assertEqual(axisAmplified.length, Math.ceil((30 * 24 * 3600) / 1920), '放大后点数 = 原始点数 / 放大倍数')
assertEqual(axisAmplified.length, 1350, "30d/'1m' 放大后 = 1350 点")
assertEqual(Number(axisAmplified[1]) - Number(axisAmplified[0]), 1920, '放大后相邻点距 = 1920s')
assertEqual(amplifyStep(start, end30d, '1m'), '32m', "amplifyStep('1m') → '32m'（供查询使用）")
assertEqual(amplifyStep(start, end30d, '1h'), '1h', "amplifyStep 未超限时原样返回 '1h'")

// 自定义 maxPoints：0~1000/'1s' 原始 1000 点 > 100 → ×2 至 16s → ceil(1000/16)=63
const axisCapped = buildTimeAxis(0, 1000, '1s', { maxPoints: 100, format: u => String(u) })
assertTrue(axisCapped.length <= 100, '自定义 maxPoints=100 生效')
assertEqual(axisCapped.length, 63, "1000 点放大至 16s → 63 点")

// ============================================================
// formatTimeLabel 边界（REQ-D2：≥24h 用 'MM-DD HH:mm'，否则 'HH:mm'）
// ============================================================
const t = dayjs('2026-03-15T08:30:00').unix()
assertEqual(formatTimeLabel(t, 24), '03-15 08:30', 'durationHours=24（含边界）→ MM-DD HH:mm')
assertEqual(formatTimeLabel(t, 168), '03-15 08:30', 'durationHours=168（7d）→ MM-DD HH:mm')
assertEqual(formatTimeLabel(t, 720), '03-15 08:30', 'durationHours=720（30d）→ MM-DD HH:mm')
assertEqual(formatTimeLabel(t, 23.9), '08:30', 'durationHours<24 → HH:mm')
assertEqual(formatTimeLabel(t, 1), '08:30', 'durationHours=1 → HH:mm')

// ============================================================
// smartStep（可选能力）
// ============================================================
assertEqual(smartStep(start, end30d), '1h', "30d 目标 600 点建议 '1h'（720 点最接近）")
assertEqual(smartStep(start, end7d, 336), '30m', "7d 目标 336 点建议 '30m'（精确命中）")
assertEqual(smartStep(start, start + 3600), '10s', "1h 范围建议最小档 '10s'（满足服务端 ≥10s）")

// ============================================================
// nearestIndexInSorted（VM 时间戳相位错位容差吸附，2026-12-11 修复）
// ============================================================
const grid = [1000, 1060, 1120, 1180] // 步长 60 的公共轴
assertEqual(nearestIndexInSorted(grid, 1060, 30), 1, '网格对齐：精确命中')
assertEqual(nearestIndexInSorted(grid, 1050, 30), 1, 'VM 相位错位（target=1050，距 1060 仅 10s）容差内命中相邻点')
assertEqual(nearestIndexInSorted(grid, 1055, 30), 1, '相位错位持平（1055 距 1000/1060 均为 55/5）取近点 1060')
assertEqual(nearestIndexInSorted(grid, 1040, 30), 1, '1040 距 1060 仅 20s，容差 30 内命中')
assertEqual(nearestIndexInSorted(grid, 1048, 10), -1, '超出容差（最近点 12s > 10s）返回 -1')
assertEqual(nearestIndexInSorted(grid, 1048, 12), 1, '容差放宽至 12s 时命中 1060')
assertEqual(nearestIndexInSorted([500], 500, 0), 0, '单点轴：精确命中')
assertEqual(nearestIndexInSorted([500], 501, 0), -1, '单点轴：容差 0 时不命中')

// ============================================================
// 汇总：有失败则抛错（非 0 退出）
// ============================================================
const summary = `timeAxis.test.ts: ${passed} passed, ${failures.length} failed`
if (failures.length > 0) {
  console.error(summary)
  for (const f of failures) console.error(`  FAIL ${f}`)
  throw new Error(summary)
}
console.log(summary)
