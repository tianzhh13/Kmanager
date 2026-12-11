import React, { useState, useEffect, useCallback } from 'react'
import { Alert, Button, Modal, Spin } from 'antd'
import EChartsReact from 'echarts-for-react/lib/core'
import echarts from '../../utils/echarts'
import dayjs, { Dayjs } from 'dayjs'
import { useSearchParams } from 'react-router-dom'
import DashboardGrid from '../../components/DashboardGrid'
import { usePromqlOverrides, useDefaultPromqls, PromqlDebugger, PromqlDebugButton } from '../../components/PromqlDebugger'
import { ClusterMetricsResponse, metricsAPI, BatchQueryItemV2, extractInstantValue, extractMultiSeriesRaw, VMErrorResponse, VMQueryResponse } from '../../services/metrics'
import { amplifyStep, buildTimeAxis, formatTimeLabel, nearestIndexInSorted } from '../../utils/timeAxis'
import { useAsyncLoad } from '../../hooks/useAsyncLoad'
import { useAutoRefresh } from '../../hooks/useAutoRefresh'
import { buildLineChartOption, formatBytesForChart } from '../../utils/chartOptions'
import { StatCard, SectionTitle } from '../../components/bento'

interface ClusterOption {
  cluster_id: number
  cluster_name: string
}

interface ClusterOverviewProps {
  cluster: ClusterOption
  timeRange: 'quick' | 'custom'
  quickRange: string
  customRange: [Dayjs, Dayjs] | null
  metrics: ClusterMetricsResponse | null
  jmxAvailable?: boolean
}

const ClusterOverview: React.FC<ClusterOverviewProps> = ({ cluster, timeRange, quickRange, customRange, metrics, jmxAvailable }) => {
  const [searchParams, setSearchParams] = useSearchParams()
  const [overviewStats, setOverviewStats] = useState({
    topicPartitionTotal: null as number | null,
    consumerGroupMemberCount: null as number | null,
    consumerGroupMemberTotal: null as number | null,
    isrTotal: null as number | null,
    nonPreferredLeaderCount: null as number | null,
    activeBrokerCount: null as number | null,
    fencedBrokerCount: null as number | null,
    globalPartitionCount: null as number | null,
    globalTopicCount: null as number | null,
    preferredReplicaImbalance: null as number | null,
    offlinePartitionsCount: null as number | null,
    activeControllerCount: null as number | null,
    offlineLogDirectoryCount: null as number | null,
    logDirectoryOffline: null as number | null,
  })

  type TimeSeries = { times: string[]; values: (number | null)[] }
  const [produceRateData, setProduceRateData] = useState<TimeSeries>({ times: [], values: [] })
  const [consumeRateData, setConsumeRateData] = useState<TimeSeries>({ times: [], values: [] })
  const [lagTrendData, setLagTrendData] = useState<TimeSeries>({ times: [], values: [] })
  const [bytesInData, setBytesInData] = useState<TimeSeries>({ times: [], values: [] })
  const [bytesOutData, setBytesOutData] = useState<TimeSeries>({ times: [], values: [] })
  const [bytesRejectedData, setBytesRejectedData] = useState<TimeSeries>({ times: [], values: [] })
  const [messagesInRateData, setMessagesInRateData] = useState<TimeSeries>({ times: [], values: [] })
  const [failedProduceRateData, setFailedProduceRateData] = useState<TimeSeries>({ times: [], values: [] })
  const [failedFetchRateData, setFailedFetchRateData] = useState<TimeSeries>({ times: [], values: [] })
  const [dataCorruptionStats, setDataCorruptionStats] = useState({
    invalidMagicNumber: null as number | null,
    invalidCrc: null as number | null,
    invalidOffset: null as number | null,
  })
  const [debugOpen, setDebugOpen] = useState(false)
  const [lagModalOpen, setLagModalOpen] = useState(false)
  // Task 4.2：数据加载期 Spin + 失败 Alert（含重试），替代 console.error 静默
  const [historyLoading, setHistoryLoading] = useState(false)
  const [historyError, setHistoryError] = useState<string | null>(null)
  // V2 迁移：查询走服务端注册表 key+args，前端不再拼 PromQL；q() 覆盖不再参与请求构造，
  // PromqlDebugger 仅保留只读排查入口（overrides 不再影响实际查询）
  const { overrides, getQ, setOverride, resetOverride, resetAll } = usePromqlOverrides('cluster_overview')
  const { defaultPromqls } = useDefaultPromqls(getQ)

  const queryLabels: Record<string, string> = {
    topicPartitions: '分区总数',
    cgMemberCount: '消费组数量',
    cgMemberTotal: '消费组成员',
    isrTotal: 'ISR 总数',
    nonPreferred: '非首选 Leader',
    activeBroker: '活跃 Broker',
    fencedBroker: '不健康 Broker',
    globalPartition: '全局分区数',
    globalTopic: '全局 Topic 数',
    replicaImbalance: '副本不均衡',
    offlinePartitions: '离线分区数',
    activeController: '活跃 Controller',
    offlineLogDirCount: '离线日志目录',
    logDirOffline: '日志目录状态',
    invalidMagic: '无效 Magic',
    invalidCrc: '无效 CRC',
    invalidOffset: '无效 Offset',
    produceRate: '集群生产速率',
    consumeRate: '集群消费速率',
    lagTrend: '消费者组总 Lag',
    bytesIn: '字节流入速率',
    bytesOut: '字节流出速率',
    bytesRejected: '拒绝字节速率',
    failedProduce: '生产请求失败率',
    failedFetch: '拉取请求失败率',
    messagesIn: '消息流入速率',
  }

  /** 获取时间范围 */
  const getTimeRange = useCallback((): { start: Dayjs; end: Dayjs; step: string } => {
    let end: Dayjs
    let start: Dayjs
    let step: string

    if (timeRange === 'custom' && customRange) {
      start = customRange[0]
      end = customRange[1]
      const durationMinutes = end.diff(start, 'minute')
      if (durationMinutes <= 30) {
        step = '30s'
      } else if (durationMinutes <= 120) {
        step = '1m'
      } else if (durationMinutes <= 360) {
        step = '2m'
      } else if (durationMinutes <= 1440) {
        step = '5m'
      } else {
        step = '10m'
      }
    } else {
      end = dayjs()
      switch (quickRange) {
        case '5m': start = end.subtract(5, 'minute'); step = '30s'; break
        case '15m': start = end.subtract(15, 'minute'); step = '30s'; break
        case '30m': start = end.subtract(30, 'minute'); step = '30s'; break
        case '1h': start = end.subtract(1, 'hour'); step = '1m'; break
        case '3h': start = end.subtract(3, 'hour'); step = '2m'; break
        case '6h': start = end.subtract(6, 'hour'); step = '2m'; break
        case '12h': start = end.subtract(12, 'hour'); step = '5m'; break
        case '24h': start = end.subtract(24, 'hour'); step = '5m'; break
        case '2d': start = end.subtract(2, 'day'); step = '10m'; break
        case '7d': start = end.subtract(7, 'day'); step = '30m'; break
        case '30d': start = end.subtract(30, 'day'); step = '1h'; break
        default: start = end.subtract(1, 'hour'); step = '1m'
      }
    }

    return { start, end, step }
  }, [timeRange, quickRange, customRange])

  /** 加载历史数据（单次批量请求替代 N 次独立请求；V2：key+args 白名单模式，spec Task 4.1）。
   *  竞态防护由外层 useAsyncLoad.run 包装提供（Task 13.1 / REQ-D3）。 */
  const loadHistoryRaw = useCallback(async () => {
    if (!cluster) return
    setHistoryLoading(true)
    setHistoryError(null)
    try {
      const { start, end, step } = getTimeRange()
      const startUnix = start.unix()
      const endUnix = end.unix()
      const instantStart = dayjs().subtract(1, 'minute').unix()
      const instantEnd = dayjs().unix()
      // 点数超限时放大 step，保证查询 step 与时间轴口径一致（服务端 range 点数上限 2000）
      const queryStep = amplifyStep(startUnix, endUnix, step)
      const durationHours = (endUnix - startUnix) / 3600

      // 构建所有查询（key 见 internal/service/monitor/promql.go Registry；
      // cluster 由服务端按路由 :id 注入，args 不传集群）
      const queries: BatchQueryItemV2[] = [
        // 即时查询：AdminClient 指标（保持现有「最近1分钟 + step 60s 的 range」语义）
        { id: 'topicPartitions', key: 'topicPartitions', start: instantStart, end: instantEnd, step: '60s' },
        { id: 'cgMemberCount', key: 'cgMemberCount', start: instantStart, end: instantEnd, step: '60s' },
        { id: 'cgMemberTotal', key: 'cgMemberTotal', start: instantStart, end: instantEnd, step: '60s' },
        { id: 'isrTotal', key: 'isrTotal', start: instantStart, end: instantEnd, step: '60s' },
        { id: 'nonPreferred', key: 'nonPreferred', start: instantStart, end: instantEnd, step: '60s' },
        // 即时查询：JMX 指标（仅 JMX Exporter 可用时才查）
        ...(jmxAvailable ? [
          { id: 'activeBroker', key: 'activeBroker', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'fencedBroker', key: 'fencedBroker', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'globalPartition', key: 'globalPartition', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'globalTopic', key: 'globalTopic', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'replicaImbalance', key: 'replicaImbalance', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'offlinePartitions', key: 'offlinePartitions', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'activeController', key: 'activeController', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'offlineLogDirCount', key: 'offlineLogDirCount', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'logDirOffline', key: 'logDirOffline', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'invalidMagic', key: 'invalidMagic', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'invalidCrc', key: 'invalidCrc', start: instantStart, end: instantEnd, step: '60s' },
          { id: 'invalidOffset', key: 'invalidOffset', start: instantStart, end: instantEnd, step: '60s' },
        ] : []),
        // 范围查询：AdminClient 指标（始终查询）
        { id: 'produceRate', key: 'produceRate', start: startUnix, end: endUnix, step: queryStep },
        { id: 'consumeRate', key: 'consumeRate', start: startUnix, end: endUnix, step: queryStep },
        { id: 'lagTrend', key: 'lagTrend', start: startUnix, end: endUnix, step: queryStep },
        // 范围查询：JMX 指标（仅 JMX Exporter 可用时才查；bytesIn/bytesOut 与 BrokerMonitor 同名，Registry 加页面前缀消歧）
        ...(jmxAvailable ? [
          { id: 'bytesIn', key: 'clusterOverview.bytesIn', start: startUnix, end: endUnix, step: queryStep },
          { id: 'bytesOut', key: 'clusterOverview.bytesOut', start: startUnix, end: endUnix, step: queryStep },
          { id: 'bytesRejected', key: 'bytesRejected', start: startUnix, end: endUnix, step: queryStep },
          { id: 'failedProduce', key: 'failedProduce', start: startUnix, end: endUnix, step: queryStep },
          { id: 'failedFetch', key: 'failedFetch', start: startUnix, end: endUnix, step: queryStep },
          { id: 'messagesIn', key: 'messagesIn', start: startUnix, end: endUnix, step: queryStep },
        ] : []),
      ]

      // 单次批量请求（V2：路由绑定集群 :id，RequireClusterAccess 生效）
      const res = await metricsAPI.batchQueryV2(cluster.cluster_id, queries)
      const r = res.data.results

      // error 响应窄化为 undefined（extractInstantValue 仅接受成功响应；
      // r[key] 为 {status:'error'} 时各 extract 函数安全返回 null → 卡片显示「暂无数据」）
      const successOf = (id: string): VMQueryResponse | undefined => {
        const resp = r[id]
        return resp?.status === 'success' ? resp : undefined
      }

      // 提取即时值
      setOverviewStats({
        topicPartitionTotal: extractInstantValue(successOf('topicPartitions')),
        consumerGroupMemberCount: extractInstantValue(successOf('cgMemberCount')),
        consumerGroupMemberTotal: extractInstantValue(successOf('cgMemberTotal')),
        isrTotal: extractInstantValue(successOf('isrTotal')),
        nonPreferredLeaderCount: extractInstantValue(successOf('nonPreferred')),
        activeBrokerCount: extractInstantValue(successOf('activeBroker')),
        fencedBrokerCount: extractInstantValue(successOf('fencedBroker')),
        globalPartitionCount: extractInstantValue(successOf('globalPartition')),
        globalTopicCount: extractInstantValue(successOf('globalTopic')),
        preferredReplicaImbalance: extractInstantValue(successOf('replicaImbalance')),
        offlinePartitionsCount: extractInstantValue(successOf('offlinePartitions')),
        activeControllerCount: extractInstantValue(successOf('activeController')),
        offlineLogDirectoryCount: extractInstantValue(successOf('offlineLogDirCount')),
        logDirectoryOffline: extractInstantValue(successOf('logDirOffline')),
      })

      // 时间轴：公共 timeAxis 生成 unix 秒刻度（点数口径与后端一致，点数超限自动放大），
      // 标签统一经 formatTimeLabel 格式化（≥24h 带日期，避免跨天时间点重叠）
      const axisUnix: number[] = buildTimeAxis(startUnix, endUnix, queryStep, { format: (u) => String(u) }).map(Number)
      const fullTimes: string[] = axisUnix.map(u => formatTimeLabel(u, durationHours))

      // 将 VM 返回的稀疏时间序列按 unix 秒对齐到完整时间轴，缺失填 null。
      // 2026-12-11：改为半步长容差最近点吸附——VM query_range 的时间戳按 step 网格
      // 对齐（相位可能早于 start），与 buildTimeAxis 的 start 锚定轴整体错位时，
      // 精确相等匹配会全部落空（图表空），容差吸附免疫该错位。
      const alignToTimes = (resp: VMQueryResponse | VMErrorResponse | undefined): (number | null)[] => {
        const series = extractMultiSeriesRaw(resp)
        if (!series || series.times.length === 0) return axisUnix.map(() => null)
        const spacing = axisUnix.length > 1 ? axisUnix[1] - axisUnix[0] : 0
        const out: (number | null)[] = axisUnix.map(() => null)
        series.times.forEach((t, i) => {
          const idx = nearestIndexInSorted(axisUnix, t, spacing / 2)
          if (idx >= 0 && out[idx] === null) out[idx] = series.values[i]
        })
        return out
      }

      setProduceRateData({ times: fullTimes, values: alignToTimes(r['produceRate']) })
      setConsumeRateData({ times: fullTimes, values: alignToTimes(r['consumeRate']) })
      setLagTrendData({ times: fullTimes, values: alignToTimes(r['lagTrend']) })
      setBytesInData({ times: fullTimes, values: alignToTimes(r['bytesIn']) })
      setBytesOutData({ times: fullTimes, values: alignToTimes(r['bytesOut']) })
      setBytesRejectedData({ times: fullTimes, values: alignToTimes(r['bytesRejected']) })
      setFailedProduceRateData({ times: fullTimes, values: alignToTimes(r['failedProduce']) })
      setFailedFetchRateData({ times: fullTimes, values: alignToTimes(r['failedFetch']) })
      setMessagesInRateData({ times: fullTimes, values: alignToTimes(r['messagesIn']) })

      setDataCorruptionStats({
        invalidMagicNumber: extractInstantValue(successOf('invalidMagic')),
        invalidCrc: extractInstantValue(successOf('invalidCrc')),
        invalidOffset: extractInstantValue(successOf('invalidOffset')),
      })
    } catch (error) {
      // 失败可见化（Task 4.2）：顶部 Alert + 重试按钮，替代 console.error 静默
      setHistoryError(error instanceof Error ? error.message : '监控数据加载失败，请稍后重试')
    } finally {
      setHistoryLoading(false)
    }
  }, [cluster, getTimeRange, jmxAvailable])

  // Task 13.1：竞态防护 + 60s 自动刷新（隐藏暂停）+ 新鲜度标注
  const { run: guardedLoad } = useAsyncLoad()
  const loadHistory = useCallback(() => guardedLoad(loadHistoryRaw), [guardedLoad, loadHistoryRaw])
  const { lastUpdatedAt } = useAutoRefresh(loadHistory, { enabled: Boolean(cluster) })

  useEffect(() => {
    if (cluster) {
      loadHistory()
    }
  }, [cluster, quickRange, customRange, timeRange, loadHistory])

  return (
    <>
      {!metrics?.jmx_exporter_available && (
        <Alert message="JMX Exporter 未配置或不可用" description="请在集群配置中设置 JMX Exporter URL 以获取 Broker 指标" type="warning" showIcon style={{ marginBottom: 16 }} />
      )}
      {!metrics?.kafka_exporter_available && (
        <Alert message="Kafka 连接失败" description="无法连接到 Kafka 集群获取消费者组信息" type="error" showIcon style={{ marginBottom: 16 }} />
      )}

      {historyError && (
        <Alert
          message="监控数据加载失败"
          description={historyError}
          type="error"
          showIcon
          action={<Button size="small" danger onClick={loadHistory}>重试</Button>}
          style={{ marginBottom: 16 }}
        />
      )}

      <Spin spinning={historyLoading}>
      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
        {lastUpdatedAt ? (
          <span style={{ fontSize: 12, color: 'var(--text-3)' }}>
            更新于 {dayjs(lastUpdatedAt).format('HH:mm:ss')} · 每 60s 自动刷新
          </span>
        ) : <span />}
        <PromqlDebugButton onClick={() => setDebugOpen(true)} overrideCount={Object.keys(overrides).length} />
      </div>

      <DashboardGrid
        storageKey="cluster-overview"
        cols={{ lg: 12, md: 12, sm: 6, xs: 4 }}
        rowHeight={50}
        items={[
          // ===== 第一行：集群基础信息（始终显示） =====
          { i: 'broker-count', x: 0, y: 0, w: 3, h: 2, component: <StatCard label="BROKER COUNT" value={metrics?.broker_count ?? null} color="#3b82f6" /> },
          { i: 'topic-count', x: 3, y: 0, w: 3, h: 2, component: <StatCard label="TOPIC COUNT" value={metrics?.topic_count ?? null} color="#10b981" /> },
          { i: 'partition-total', x: 6, y: 0, w: 3, h: 2, component: <StatCard label="PARTITION TOTAL" value={overviewStats.topicPartitionTotal} /> },
          { i: 'cg-count', x: 9, y: 0, w: 3, h: 2, component: <StatCard label="CONSUMER GROUPS" value={metrics?.consumer_groups?.length ?? null} color="#f59e0b" /> },

          // ===== 第二行：消费组 + ISR 信息（AdminClient 指标，始终显示） =====
          { i: 'cg-member', x: 0, y: 2, w: 3, h: 2, component: <StatCard label="CG MEMBERS" value={overviewStats.consumerGroupMemberTotal} /> },
          { i: 'isr-total', x: 3, y: 2, w: 3, h: 2, component: <StatCard label="ISR TOTAL" value={overviewStats.isrTotal} color="#10b981" /> },
          { i: 'non-preferred', x: 6, y: 2, w: 3, h: 2, component: <StatCard label="NON-PREFERRED LEADER" value={overviewStats.nonPreferredLeaderCount === -1 ? null : overviewStats.nonPreferredLeaderCount} color={overviewStats.nonPreferredLeaderCount != null && overviewStats.nonPreferredLeaderCount > 0 ? '#ef4444' : '#10b981'} /> },
          { i: 'total-lag', x: 9, y: 2, w: 3, h: 2, component: <StatCard label="TOTAL LAG" value={metrics?.consumer_groups?.reduce((sum, g) => sum + g.total_lag, 0) ?? null} color="#ef4444" onClick={() => setLagModalOpen(true)} /> },

          // ===== JMX Stat 卡片（仅 JMX Exporter 可用时显示） =====
          ...(jmxAvailable ? [
          { i: 'active-broker', x: 0, y: 4, w: 3, h: 2, component: <StatCard label="ACTIVE BROKER" value={overviewStats.activeBrokerCount} /> },
          { i: 'fenced-broker', x: 3, y: 4, w: 3, h: 2, component: <StatCard label="UNHEALTHY BROKER" value={overviewStats.fencedBrokerCount} color={overviewStats.fencedBrokerCount === 0 ? '#10b981' : overviewStats.fencedBrokerCount == null ? undefined : '#ef4444'} /> },
          { i: 'replica-imbalance', x: 6, y: 4, w: 3, h: 2, component: <StatCard label="REPLICA IMBALANCE" value={overviewStats.preferredReplicaImbalance} color={overviewStats.preferredReplicaImbalance === 0 ? '#10b981' : overviewStats.preferredReplicaImbalance == null ? undefined : '#ef4444'} /> },
          { i: 'offline-partitions', x: 9, y: 4, w: 3, h: 2, component: <StatCard label="OFFLINE PARTITIONS" value={overviewStats.offlinePartitionsCount} color={overviewStats.offlinePartitionsCount === 0 ? '#10b981' : overviewStats.offlinePartitionsCount == null ? undefined : '#ef4444'} /> },
          { i: 'active-controller', x: 0, y: 6, w: 3, h: 2, component: <StatCard label="ACTIVE CONTROLLER" value={overviewStats.activeControllerCount} color={overviewStats.activeControllerCount === 1 ? '#10b981' : overviewStats.activeControllerCount == null ? undefined : '#ef4444'} /> },
          { i: 'offline-log-dir', x: 3, y: 6, w: 3, h: 2, component: <StatCard label="OFFLINE LOG DIR" value={overviewStats.offlineLogDirectoryCount} color={overviewStats.offlineLogDirectoryCount === 0 ? '#10b981' : overviewStats.offlineLogDirectoryCount == null ? undefined : '#ef4444'} /> },
          { i: 'log-dir-status', x: 6, y: 6, w: 3, h: 2, component: <StatCard label="LOG DIR STATUS" value={overviewStats.logDirectoryOffline === 0 ? '正常' : overviewStats.logDirectoryOffline == null ? null : '异常'} color={overviewStats.logDirectoryOffline === 0 ? '#10b981' : overviewStats.logDirectoryOffline == null ? undefined : '#ef4444'} /> },
          { i: 'invalid-magic', x: 9, y: 6, w: 3, h: 2, component: <StatCard label="INVALID MAGIC" value={dataCorruptionStats.invalidMagicNumber} color={dataCorruptionStats.invalidMagicNumber === 0 ? '#10b981' : dataCorruptionStats.invalidMagicNumber == null ? undefined : '#ef4444'} /> },
          { i: 'invalid-crc', x: 0, y: 8, w: 3, h: 2, component: <StatCard label="INVALID CRC" value={dataCorruptionStats.invalidCrc} color={dataCorruptionStats.invalidCrc === 0 ? '#10b981' : dataCorruptionStats.invalidCrc == null ? undefined : '#ef4444'} /> },
          { i: 'invalid-offset', x: 3, y: 8, w: 3, h: 2, component: <StatCard label="INVALID OFFSET" value={dataCorruptionStats.invalidOffset} color={dataCorruptionStats.invalidOffset === 0 ? '#10b981' : dataCorruptionStats.invalidOffset == null ? undefined : '#ef4444'} /> },
          ] : []),

          // ===== 趋势图 =====
          // AdminClient 趋势图（始终显示）
          { i: 'lag-chart', x: 0, y: 10, w: 12, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="消费者组总 Lag" /><EChartsReact echarts={echarts} key={`lag-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', lagTrendData, '#ef4444')} style={{ height: 250 }} notMerge={true} /></div></div> },
          { i: 'produce-rate', x: 0, y: 16, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="集群生产速率" /><EChartsReact echarts={echarts} key={`pr-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', produceRateData, '#3b82f6', 'msg/s')} style={{ height: 250 }} notMerge={true} /></div></div> },
          { i: 'consume-rate', x: 6, y: 16, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="集群消费速率" /><EChartsReact echarts={echarts} key={`cr-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', consumeRateData, '#10b981', 'msg/s')} style={{ height: 250 }} notMerge={true} /></div></div> },
          // JMX 趋势图（仅 JMX Exporter 可用时显示）
          ...(jmxAvailable ? [
          { i: 'bytes-in', x: 0, y: 22, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="字节流入速率" /><EChartsReact echarts={echarts} key={`bi-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', bytesInData, '#10b981', 'bytes/s', formatBytesForChart)} style={{ height: 250 }} notMerge={true} /></div></div> },
          { i: 'bytes-out', x: 6, y: 22, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="字节流出速率" /><EChartsReact echarts={echarts} key={`bo-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', bytesOutData, '#f59e0b', 'bytes/s', formatBytesForChart)} style={{ height: 250 }} notMerge={true} /></div></div> },
          { i: 'messages-in', x: 0, y: 28, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="消息流入速率" /><EChartsReact echarts={echarts} key={`mi-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', messagesInRateData, '#8b5cf6', 'msg/s')} style={{ height: 250 }} notMerge={true} /></div></div> },
          { i: 'bytes-rejected', x: 6, y: 28, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="拒绝字节速率" /><EChartsReact echarts={echarts} key={`br-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', bytesRejectedData, '#ef4444', 'bytes/s', formatBytesForChart)} style={{ height: 250 }} notMerge={true} /></div></div> },
          { i: 'failed-produce', x: 0, y: 34, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="生产请求失败率" /><EChartsReact echarts={echarts} key={`fp-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', failedProduceRateData, '#ef4444', '次/秒')} style={{ height: 250 }} notMerge={true} /></div></div> },
          { i: 'failed-fetch', x: 6, y: 34, w: 6, h: 6, component: <div className="bento-card"><div className="bento-card-inner"><SectionTitle title="拉取请求失败率" /><EChartsReact echarts={echarts} key={`ff-${cluster?.cluster_id}-${quickRange}`} option={buildLineChartOption('', failedFetchRateData, '#f59e0b', '次/秒')} style={{ height: 250 }} notMerge={true} /></div></div> },
          ] : []),
        ]}
      />
      </Spin>
      <PromqlDebugger
        open={debugOpen}
        onClose={() => setDebugOpen(false)}
        defaultPromqls={defaultPromqls.current}
        overrides={overrides}
        onSetOverride={setOverride}
        onResetOverride={resetOverride}
        onResetAll={resetAll}
        labelMap={queryLabels}
      />
      <Modal
        title="消费组 Lag 详情"
        open={lagModalOpen}
        onCancel={() => setLagModalOpen(false)}
        footer={null}
        width={750}
      >
        <div className="bento-table-header" style={{ gridTemplateColumns: 'minmax(180px, 1.5fr) minmax(150px, 1fr) 90px 70px' }}>
          <div>Consumer Group</div>
          <div>Topic</div>
          <div style={{ textAlign: 'right' }}>Lag</div>
          <div style={{ textAlign: 'right' }}>Members</div>
        </div>
        <div className="bento-table-body">
          {(!metrics?.consumer_groups || metrics.consumer_groups.length === 0) ? (
            <div style={{ textAlign: 'center', padding: 24, color: 'var(--text-3)' }}>暂无消费组数据</div>
          ) : (
            metrics.consumer_groups
              .filter(g => g.total_lag > 0)
              .sort((a, b) => b.total_lag - a.total_lag)
              .map((g, i) => (
              <div key={i} className="bento-table-row" style={{ gridTemplateColumns: 'minmax(180px, 1.5fr) minmax(150px, 1fr) 90px 70px', cursor: 'pointer' }}
                onClick={() => {
                  setLagModalOpen(false)
                  const params = new URLSearchParams(searchParams)
                  params.set('tab', 'topic')
                  params.set('topicName', g.topics?.[0]?.topic || '')
                  params.set('consumerGroup', g.group_id)
                  setSearchParams(params, { replace: true })
                }}>
                <span className="bento-table-cell-wrap" style={{ fontSize: 12, fontFamily: 'var(--font-mono)', wordBreak: 'break-all', color: 'var(--brand)', fontWeight: 600 }} title={g.group_id}>
                  {g.group_id}
                </span>
                <span className="bento-table-cell-wrap" style={{ fontSize: 12 }} title={g.topics?.map(t => t.topic).join(', ')}>{g.topics?.map(t => t.topic).join(', ') || '-'}</span>
                <span style={{ fontSize: 12, textAlign: 'right', color: g.total_lag > 0 ? '#ef4444' : 'var(--text-3)', fontFamily: 'var(--font-mono)' }}>{g.total_lag?.toLocaleString() ?? 0}</span>
                <span style={{ fontSize: 12, textAlign: 'right' }}>{g.member_count ?? '-'}</span>
              </div>
            ))
          )}
        </div>
      </Modal>
    </>
  )
}

export default React.memo(ClusterOverview)
