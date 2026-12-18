import axios from './api'
import dayjs from 'dayjs'

// ============================================================
// Broker 指标（来自 JMX Exporter）
// ============================================================

export interface BrokerMetrics {
  bytes_in_per_sec: number
  bytes_out_per_sec: number
  messages_in_per_sec: number
  total_log_size_bytes: number
  under_replicated_partitions: number
  offline_partitions_count: number
  active_controller_count: number
}

// ============================================================
// 消费者组信息（来自内置 Kafka Exporter）
// ============================================================

export interface PartitionLag {
  partition: number
  current_offset: number
  end_offset: number
  lag: number
  lag_seconds: number
}

export interface TopicLag {
  topic: string
  partitions: PartitionLag[]
  current_offset: number
  end_offset: number
  lag: number
}

export interface ConsumerGroupInfo {
  group_id: string
  state: string
  member_count: number
  total_lag: number
  topics: TopicLag[]
  /** 全部分区 offset 拉取成功才为 true（后端 Task 7.3 提供）；false 时 lag 应展示「暂无数据」而非 0 */
  lag_available?: boolean
}

// ============================================================
// 集群指标响应（整合 JMX + Kafka Exporter）
// ============================================================

export interface ClusterMetricsResponse {
  cluster_id: number
  broker_metrics: BrokerMetrics | null
  consumer_groups: ConsumerGroupInfo[]
  broker_count: number
  topic_count: number
  jmx_exporter_available: boolean
  kafka_exporter_available: boolean
}

// ============================================================
// 历史指标（用于折线图）
// ============================================================

export interface MetricsHistoryItem {
  id: number
  cluster_id: number
  timestamp: string
  messages_in_per_sec: number
  bytes_in_per_sec: number
  bytes_out_per_sec: number
  total_log_size_bytes: number
  under_replicated_partitions: number
  offline_partitions_count: number
  total_lag: number
  consumer_group_count: number
  broker_count: number
  topic_count: number
}

// ============================================================
// VictoriaMetrics 查询类型
// ============================================================

export interface VMQueryResponse {
  status: string
  data: {
    result: Array<{
      metric: Record<string, string>
      values: Array<[number, string]>
    }>
  }
}

// ============================================================
// 批量查询 V2 类型（key + args 白名单模式，REQ-B1/B2；spec §6 D5）
// 旧版裸 query 的 BatchQueryItem / batchQuery 已随页面全量迁移删除（Task 15.1）
// ============================================================

/** V2 失败响应（REQ-A3：逐条可区分失败语义，错误不入缓存） */
export interface VMErrorResponse {
  status: 'error'
  errorType: string
}

export interface BatchQueryItemV2 {
  id: string
  key: string          // 服务端注册表 metricKey（PromQL 由服务端生成，前端不再拼 query）
  start: number        // unix timestamp（秒）
  end: number          // unix timestamp（秒）
  step: string         // 如 '30s' / '5m' / '1h' / '1d'（服务端白名单 ^\d+(s|m|h|d)$ 且 ≥10s）
  instant?: boolean    // true 表示即时查询（忽略 start/end）
  args?: Record<string, string>
}

export interface BatchQueryResponseV2 {
  results: Record<string, VMQueryResponse | VMErrorResponse>
}

/** PromQL 注册表只读视图条目（服务端渲染） */
export interface PromqlRegistryEntry {
  key: string
  template: string
  rendered?: string
  kind: 'range' | 'instant' | 'both' | string
  rate_window?: string
  missing_args?: string[]
}

// ============================================================
// 批量查询结果提取工具函数
// ============================================================

/** 提取即时值（取最后一个数据点） */
export function extractInstantValue(response: VMQueryResponse | undefined): number | null {
  // 2026-12-11 防御性修复：status=success 但缺 data/result 的畸形响应会导致
  // `undefined.length` 崩溃，异常沿 loadBrokerChartData 上抛被 catch 吞掉，
  // 整页图表全部保持空——单条畸形序列降级为 null（卡片「暂无数据」），页面其余图表不受影响。
  // eslint-disable-next-line no-console
  const detail = response && response.status === 'success' && !response.data?.result
    ? `malformed VM instant response: ${JSON.stringify(response).slice(0, 300)}`
    : null
  if (detail) console.error(detail)
  if (!response || response.status !== 'success' || !response.data?.result?.length) return null
  const values = response.data.result[0].values
  if (!values?.length) return null
  return parseFloat(values[values.length - 1][1]) || 0
}

/** 提取范围值（时间序列） */
export function extractRangeValues(response: VMQueryResponse | undefined): Array<[number, string]> {
  if (!response || response.status !== 'success' || !response.data?.result?.length) return []
  return response.data.result[0].values || []
}
// 注：extractRangeValues 返回的即原始 [unix, string] 对，V2 场景直接复用本函数，无需新版本

/** 提取多 series 值（按 broker_id 分组） */
export function extractMultiSeries(response: VMQueryResponse | undefined): {
  single: { times: string[]; values: number[] } | null
  brokers: Record<string, { times: string[]; values: number[] }>
} {
  if (!response || response.status !== 'success' || !response.data?.result) return { single: null, brokers: {} }
  const results = response.data.result
  if (!results.length) return { single: null, brokers: {} }

  const brokers: Record<string, { times: string[]; values: number[] }> = {}
  results.forEach(r => {
    const brokerId = r.metric.broker_id || 'unknown'
    brokers[brokerId] = {
      times: r.values.map(v => dayjs.unix(v[0]).format('HH:mm')),
      values: r.values.map(v => parseFloat(v[1]) || 0),
    }
  })

  // 保留 single 字段向后兼容（getBrokerLatencyChartOption / 副本 Lag 使用）
  if (results.length === 1) {
    return {
      single: brokers[Object.keys(brokers)[0]] || null,
      brokers,
    }
  }
  return { single: null, brokers }
}

/** 提取错误速率数据（按 request/error 分组） */
export function extractErrorRate(response: VMQueryResponse | undefined): Record<string, { times: string[]; values: number[] }> {
  if (!response || response.status !== 'success' || !response.data?.result?.length) return {}
  const results = response.data.result
  if (!results.length) return {}
  const groups: Record<string, { times: string[]; values: number[] }> = {}
  results.forEach(r => {
    const key = `${r.metric.request || 'unknown'}/${r.metric.error || 'unknown'}`
    groups[key] = {
      times: r.values.map(v => dayjs.unix(v[0]).format('HH:mm')),
      values: r.values.map(v => parseFloat(v[1]) || 0),
    }
  })
  return groups
}

// ============================================================
// V2 提取工具（返回原始 unix 时间戳，不做任何格式化）
// 页面经 utils/timeAxis 的 formatTimeLabel 统一格式化（REQ-D2），
// 修复 BrokerMonitor ≥24h 视图 'HH:mm' 标签整天重复导致的对不齐问题
// ============================================================

export interface RawSeries {
  times: number[]   // 原始 unix 时间戳（秒）
  values: number[]
}

/** V2：提取首条/单条序列的原始时间戳与数值；失败响应（status==='error'）或空数据安全返回 null，不抛错 */
export function extractMultiSeriesRaw(response: VMQueryResponse | VMErrorResponse | undefined): RawSeries | null {
  if (!response || response.status !== 'success' || !response.data?.result) return null
  const results = response.data.result
  if (!results.length) return null
  // 与 extractMultiSeries.single 语义对应：仅单条序列时返回，多条用 extractMultiSeriesRawByBroker
  if (results.length !== 1) return null
  const first = results[0]
  return {
    times: first.values.map(v => v[0]),
    values: first.values.map(v => parseFloat(v[1]) || 0),
  }
}

/** V2：按 broker_id 分组提取（结构与 extractMultiSeries 对应，times 为原始 unix 时间戳） */
export function extractMultiSeriesRawByBroker(response: VMQueryResponse | VMErrorResponse | undefined): {
  single: RawSeries | null
  brokers: Record<string, RawSeries>
} {
  if (!response || response.status !== 'success' || !response.data?.result) return { single: null, brokers: {} }
  const results = response.data.result
  if (!results.length) return { single: null, brokers: {} }
  const brokers: Record<string, RawSeries> = {}
  results.forEach(r => {
    const brokerId = r.metric.broker_id || 'unknown'
    brokers[brokerId] = {
      times: r.values.map(v => v[0]),
      values: r.values.map(v => parseFloat(v[1]) || 0),
    }
  })
  if (results.length === 1) {
    return { single: brokers[Object.keys(brokers)[0]] || null, brokers }
  }
  return { single: null, brokers }
}

/** V2：按 request/error 分组提取错误速率序列（原始 unix 时间戳）；失败响应安全返回 {} */
export function extractErrorRateRaw(response: VMQueryResponse | VMErrorResponse | undefined): Record<string, RawSeries> {
  if (!response || response.status !== 'success' || !response.data?.result) return {}
  const results = response.data.result
  if (!results.length) return {}
  const groups: Record<string, RawSeries> = {}
  results.forEach(r => {
    const key = `${r.metric.request || 'unknown'}/${r.metric.error || 'unknown'}`
    groups[key] = {
      times: r.values.map(v => v[0]),
      values: r.values.map(v => parseFloat(v[1]) || 0),
    }
  })
  return groups
}

// ============================================================
// 磁盘容量提取（方案 B，2026-12-18）：kafka_log_dir_* 带 broker_id+path
// 双标签，多数据盘每盘一条序列，不能按 broker_id 单标签分组（会互相覆盖）
// ============================================================

export interface DiskSeries {
  brokerId: string
  path: string
  series: RawSeries
}

/** V2：逐盘提取磁盘序列（保留 broker_id+path 双标签）；失败/空安全返回 [] */
export function extractDiskSeriesRaw(response: VMQueryResponse | VMErrorResponse | undefined): DiskSeries[] {
  if (!response || response.status !== 'success' || !response.data?.result) return []
  return response.data.result.map(r => ({
    brokerId: r.metric.broker_id || 'unknown',
    path: r.metric.path || '',
    series: {
      times: r.values.map(v => v[0]),
      values: r.values.map(v => parseFloat(v[1]) || 0),
    },
  }))
}

/** V2：逐盘提取即时值（每序列取最后一个点）；失败/空安全返回 [] */
export function extractDiskInstantValues(response: VMQueryResponse | VMErrorResponse | undefined): Array<{ brokerId: string; path: string; value: number }> {
  if (!response || response.status !== 'success' || !response.data?.result) return []
  const out: Array<{ brokerId: string; path: string; value: number }> = []
  response.data.result.forEach(r => {
    const values = r.values
    if (!values?.length) return
    out.push({
      brokerId: r.metric.broker_id || 'unknown',
      path: r.metric.path || '',
      value: parseFloat(values[values.length - 1][1]) || 0,
    })
  })
  return out
}

// ============================================================
// API
// ============================================================

export const metricsAPI = {
  // PromQL 注册表只读视图（调试面板数据源：服务端按上下文渲染真实 PromQL）
  getPromqlRegistry: (params: { cluster_id: number; broker?: string; topic?: string; group?: string }) =>
    axios.get<{ entries: PromqlRegistryEntry[] }>('/metrics/promql-registry', { params }),

  // 获取集群指标（整合所有数据）
  getClusterMetrics: (clusterId: number) =>
    axios.get<ClusterMetricsResponse>(`/metrics/cluster/${clusterId}`),


  // 获取 Broker 指标（JMX Exporter）
  getBrokerMetrics: (clusterId: number) =>
    axios.get<BrokerMetrics>(`/metrics/broker/${clusterId}`),

  // 获取消费者组 Lag 列表（内置 Kafka Exporter）
  getConsumerGroupLags: (clusterId: number) =>
    axios.get<{ data: ConsumerGroupInfo[] }>(`/metrics/consumer-groups/${clusterId}`),

  // 获取单个消费者组详情
  getConsumerGroupInfo: (clusterId: number, groupId: string) =>
    axios.get<ConsumerGroupInfo>(`/metrics/consumer-group/${clusterId}`, { params: { group: groupId } }),

  // V2 批量查询：key+args 白名单模式，路由绑定集群 :id（RequireClusterAccess 真正生效，REQ-B2）
  // 点数超限时先用 utils/timeAxis 的 amplifyStep 放大 step，保证查询与时间轴口径一致
  batchQueryV2: (clusterId: number, queries: BatchQueryItemV2[]) =>
    axios.post<BatchQueryResponseV2>(`/metrics/batch-query/${clusterId}`, { queries }),
}

// ============================================================
// Broker 总览（Task 5.3：自 BrokerMonitor.tsx 收敛的裸 axios 调用，复用同一 axios 实例）
// ============================================================

/** 获取 Broker 总览行（broker_id / broker_host / leader_percent / replica_count / is_controller） */
export const getBrokerOverview = (clusterId: number) =>
  axios.get(`/metrics/broker-overview/${clusterId}`)
