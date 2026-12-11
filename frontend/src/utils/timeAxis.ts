import dayjs from 'dayjs'

// ============================================================
// 时间轴公共工具（spec: monitor-optimization §6 D5 / REQ-D1 / REQ-D2）
// 通用无业务：step 解析、时间轴生成、标签格式化、步长建议
// ============================================================

/** 默认最大点数（与后端 REQ-B3 的 range 点数上限一致） */
export const DEFAULT_MAX_POINTS = 2000

export type StepUnit = 'second' | 'minute' | 'hour' | 'day'

export interface ParsedStep {
  value: number
  unit: StepUnit
}

export interface BuildTimeAxisOptions {
  /** 点数上限，超过时 step 按 ×2 递进放大（默认 2000） */
  maxPoints?: number
  /** 自定义标签格式化（缺省按 formatTimeLabel 的 ≥24h 规则） */
  format?: (unix: number) => string
}

const UNIT_SECONDS: Record<StepUnit, number> = {
  second: 1,
  minute: 60,
  hour: 3600,
  day: 86400,
}

const UNIT_BY_LETTER: Record<'s' | 'm' | 'h' | 'd', StepUnit> = {
  s: 'second',
  m: 'minute',
  h: 'hour',
  d: 'day',
}

// 与后端 step 白名单一致的格式：^\d+(s|m|h|d)$
const STEP_PATTERN = /^(\d+)([smhd])$/

/** 解析 step 字符串（'30s'/'5m'/'1h'/'1d'），非法输入抛错 */
export function parseStep(step: string): ParsedStep {
  const match = STEP_PATTERN.exec(step)
  if (!match) {
    throw new Error(`Invalid step "${step}": expected positive integer + unit (s/m/h/d), e.g. "30s", "5m", "1h", "1d"`)
  }
  const value = parseInt(match[1], 10)
  if (!value) {
    throw new Error(`Invalid step "${step}": value must be > 0`)
  }
  return { value, unit: UNIT_BY_LETTER[match[2] as 's' | 'm' | 'h' | 'd'] }
}

/** step 字符串 → 秒数 */
export function stepToSeconds(step: string): number {
  const parsed = parseStep(step)
  return parsed.value * UNIT_SECONDS[parsed.unit]
}

/** 秒数 → 规整 step 字符串（优先 d/h/m，其次 s） */
function secondsToStep(seconds: number): string {
  if (seconds % UNIT_SECONDS.day === 0) return `${seconds / UNIT_SECONDS.day}d`
  if (seconds % UNIT_SECONDS.hour === 0) return `${seconds / UNIT_SECONDS.hour}h`
  if (seconds % UNIT_SECONDS.minute === 0) return `${seconds / UNIT_SECONDS.minute}m`
  return `${seconds}s`
}

function assertValidRange(startUnix: number, endUnix: number): void {
  if (!Number.isFinite(startUnix) || !Number.isFinite(endUnix)) {
    throw new Error('timeAxis: start/end must be finite unix timestamps (seconds)')
  }
  if (endUnix < startUnix) {
    throw new Error(`timeAxis: end (${endUnix}) must be >= start (${startUnix})`)
  }
}

// 开发环境仅提示一次，避免同屏多图刷屏
let amplifyWarned = false

/**
 * 点数超限时按 ×2 递进放大步长（秒）。
 * 点数口径与后端 REQ-B3 一致：ceil((end - start) / step)。
 */
function amplifyStepSeconds(startUnix: number, endUnix: number, stepSeconds: number, maxPoints: number): number {
  assertValidRange(startUnix, endUnix)
  if (!Number.isFinite(stepSeconds) || stepSeconds <= 0) {
    throw new Error(`timeAxis: invalid step seconds: ${stepSeconds}`)
  }
  const span = endUnix - startUnix
  let current = stepSeconds
  while (Math.ceil(span / current) > maxPoints) {
    current *= 2
    if (!amplifyWarned) {
      amplifyWarned = true
      // vite 注入 import.meta.env；node 环境无该对象时跳过提示
      const env = import.meta.env
      if (env && env.DEV) {
        console.warn(
          `[timeAxis] points (${Math.ceil(span / stepSeconds)}) exceed maxPoints (${maxPoints}), step amplified to ${secondsToStep(current)}`
        )
      }
    }
  }
  return current
}

/**
 * 点数超限时放大 step 并返回规整后的 step 字符串（如 30d/'1m' → '32m'）。
 * 供页面在发起 batch-query 前调用，保证查询 step 与 buildTimeAxis 轴口径一致。
 */
export function amplifyStep(
  startUnix: number,
  endUnix: number,
  step: string,
  maxPoints: number = DEFAULT_MAX_POINTS
): string {
  return secondsToStep(amplifyStepSeconds(startUnix, endUnix, stepToSeconds(step), maxPoints))
}

/**
 * 生成按 step 推进的时间轴标签数组（REQ-D1）：
 * - 点数口径与后端 REQ-B3 一致：ceil((end - start) / step)，30d/'1h' = 720 点、7d/'30m' = 336 点
 * - 起点包含，步进点 start + k*step 不超过 end；start === end 时退化为单点
 * - 点数超限（> maxPoints，默认 2000）时 step ×2 递进放大，开发环境 console.warn 一次
 * - 标签格式：默认按 formatTimeLabel 的 ≥24h 规则，可用 options.format 覆盖
 */
export function buildTimeAxis(
  startUnix: number,
  endUnix: number,
  step: string,
  options?: BuildTimeAxisOptions
): string[] {
  const maxPoints = options?.maxPoints ?? DEFAULT_MAX_POINTS
  const stepSeconds = amplifyStepSeconds(startUnix, endUnix, stepToSeconds(step), maxPoints)
  const durationHours = (endUnix - startUnix) / 3600
  const format = options?.format ?? ((unix: number) => formatTimeLabel(unix, durationHours))
  const axis: number[] = []
  for (let t = startUnix; t < endUnix; t += stepSeconds) {
    axis.push(t)
  }
  if (axis.length === 0) {
    axis.push(startUnix)
  }
  return axis.map(format)
}

/**
 * 时间标签格式化（REQ-D2）：范围 ≥24h 用 'MM-DD HH:mm' 避免跨天标签重复，否则 'HH:mm'。
 * 入参为原始 unix 时间戳（秒），由 extract*Raw 系列函数产出。
 */
export function formatTimeLabel(unix: number, durationHours: number): string {
  return dayjs.unix(unix).format(durationHours >= 24 ? 'MM-DD HH:mm' : 'HH:mm')
}

// 常用步长档位（秒），均满足后端 step 白名单（^\d+(s|m|h|d)$）与 ≥10s 约束
const SMART_STEP_LADDER = [10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 14400, 21600, 43200, 86400, 172800, 604800]

/**
 * 在升序数组中查找 target 最近的下标；偏差 ≤ tolerance 时返回该下标，否则返回 -1。
 *
 * 用途（2026-12-11 修复）：VM/Prometheus query_range 返回的时间戳按 step 网格对齐
 * （对齐相位可能早于请求 start：t = floor(start/step)*step + k*step），而前端公共轴
 * 由 buildTimeAxis 以 start 锚定。start 未落在 step 网格上时两套时间戳整体错位一个
 * 相位，按 unix 秒精确相等匹配会全部落空——表现为采集/查询均成功、图表却空
 * （Topic Monitor 不做对齐故不受影响）。按半步长容差取最近点可免疫该错位。
 */
export function nearestIndexInSorted(arr: number[], target: number, tolerance: number): number {
  let lo = 0
  let hi = arr.length - 1
  while (lo < hi) {
    const mid = (lo + hi) >> 1
    if (arr[mid] < target) lo = mid + 1
    else hi = mid
  }
  let best = lo
  if (lo > 0 && Math.abs(arr[lo - 1] - target) < Math.abs(arr[best] - target)) {
    best = lo - 1
  }
  return Math.abs(arr[best] - target) <= tolerance ? best : -1
}

/**
 * 按目标点数给出范围的建议步长（供页面选择时段时使用）：
 * 在常用档位中选取「点数最接近 targetPoints」的档位；超出档位上限时返回 ceil(span/target) 的规整值。
 */
export function smartStep(startUnix: number, endUnix: number, targetPoints = 600): string {
  assertValidRange(startUnix, endUnix)
  const span = Math.max(1, endUnix - startUnix)
  const target = Math.max(1, targetPoints)
  const ideal = span / target
  const largest = SMART_STEP_LADDER[SMART_STEP_LADDER.length - 1]
  if (ideal > largest) {
    return secondsToStep(Math.ceil(ideal))
  }
  let best = SMART_STEP_LADDER[0]
  let bestDiff = Number.POSITIVE_INFINITY
  for (const candidate of SMART_STEP_LADDER) {
    const diff = Math.abs(Math.ceil(span / candidate) - target)
    if (diff < bestDiff) {
      bestDiff = diff
      best = candidate
    }
  }
  return secondsToStep(best)
}
