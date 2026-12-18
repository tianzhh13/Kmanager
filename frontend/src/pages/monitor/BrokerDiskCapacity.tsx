import React, { useState, useEffect, useCallback } from 'react'
import { Table, Progress, Alert, Spin } from 'antd'
import type { ColumnsType } from 'antd/es/table'
import EChartsReact from 'echarts-for-react/lib/core'
import echarts from '../../utils/echarts'
import dayjs, { Dayjs } from 'dayjs'
import { SectionTitle } from '../../components/bento'
import { createMultiLineChartOption, formatBytesForChart } from '../../utils/chartOptions'
import type { MultiLineSeries } from '../../utils/chartOptions'
import {
  metricsAPI, extractDiskSeriesRaw, extractDiskInstantValues,
} from '../../services/metrics'
import type { BatchQueryItemV2 } from '../../services/metrics'
import { buildTimeAxis, formatTimeLabel, amplifyStep, nearestIndexInSorted } from '../../utils/timeAxis'
import { useAsyncLoad } from '../../hooks/useAsyncLoad'
import { useAutoRefresh } from '../../hooks/useAutoRefresh'

// BrokerDiskCapacity —— Broker 监控·磁盘容量区（方案 B，2026-12-18）
//
// 数据源：collector 远程 DescribeLogDirs v4 → kafka_log_dir_total/usable/usage_ratio gauge。
// 多数据盘：每 broker 每 log.dir 一条序列（broker_id+path 双标签），逐盘一行；
// 同一文件系统挂多个 log.dir 时 total/usable 相同 → 按 (broker,total,usable) 合并行、路径并列。
// 不依赖 JMX（Admin 通道采集），JMX 不可用时本区照常展示。
// 老版本 broker（<3.3）无序列 → 显式「未采集」提示，不伪装健康。

interface ClusterOption {
  cluster_id: number
  cluster_name: string
}

interface BrokerDiskCapacityProps {
  cluster: ClusterOption
  active: boolean
  timeRange: 'quick' | 'custom'
  quickRange: string
  customRange: [Dayjs, Dayjs] | null
  selectedBroker?: string
}

interface DiskRow {
  key: string
  brokerId: string
  paths: string[]
  total: number
  usable: number
  used: number
  usage: number // 0–1
}

const usageColor = (u: number) => (u >= 0.9 ? '#ef4444' : u >= 0.8 ? '#f59e0b' : '#10b981')

const BrokerDiskCapacity: React.FC<BrokerDiskCapacityProps> = ({
  cluster, active, timeRange, quickRange, customRange, selectedBroker = 'all',
}) => {
  const [rows, setRows] = useState<DiskRow[]>([])
  const [trend, setTrend] = useState<MultiLineSeries[]>([])
  const [loading, setLoading] = useState(false)
  const [loaded, setLoaded] = useState(false)

  // 与 BrokerMonitor 同口径的时间范围/步长
  const getTimeRange = useCallback((): { start: Dayjs; end: Dayjs; step: string } => {
    let end: Dayjs, start: Dayjs, step: string
    if (timeRange === 'custom' && customRange) {
      start = customRange[0]; end = customRange[1]
      const dm = end.diff(start, 'minute')
      step = dm <= 30 ? '30s' : dm <= 120 ? '1m' : dm <= 360 ? '2m' : dm <= 1440 ? '5m' : '10m'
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

  const loadDiskData = useCallback(async () => {
    if (!cluster) return
    setLoading(true)
    try {
      const { start, end, step } = getTimeRange()
      const startUnix = start.unix()
      const endUnix = end.unix()
      const queryStep = amplifyStep(startUnix, endUnix, step)
      const durationHours = (endUnix - startUnix) / 3600
      const bArgs = selectedBroker === 'all' ? undefined : { broker: selectedBroker }

      const queries: BatchQueryItemV2[] = [
        // 瞬时卡同模式：最近 1 分钟 + step 60s 的 range（免疫 lookback 窗口赛跑）
        { id: 'diskTotal', key: 'brokerMonitor.diskTotal', start: dayjs().subtract(1, 'minute').unix(), end: dayjs().unix(), step: '60s', args: bArgs },
        { id: 'diskUsable', key: 'brokerMonitor.diskUsable', start: dayjs().subtract(1, 'minute').unix(), end: dayjs().unix(), step: '60s', args: bArgs },
        { id: 'diskUsage', key: 'brokerMonitor.diskUsage', start: startUnix, end: endUnix, step: queryStep, args: bArgs },
      ]
      const { data: batchRes } = await metricsAPI.batchQueryV2(cluster.cluster_id, queries)
      const r = batchRes.results

      // ── 容量表：total/usable 按 broker+path 配对，同文件系统多目录合并 ──
      const totals = extractDiskInstantValues(r['diskTotal'])
      const usables = extractDiskInstantValues(r['diskUsable'])
      const usableMap = new Map(usables.map(u => [`${u.brokerId}|${u.path}`, u.value]))
      const merged = new Map<string, DiskRow>()
      totals.forEach(t => {
        if (t.value <= 0) return
        const usable = usableMap.get(`${t.brokerId}|${t.path}`) ?? 0
        // 同 broker 同 total/usable 视为同一文件系统（多 log.dir 共盘），合并路径
        const dedupeKey = `${t.brokerId}|${t.value}|${usable}`
        const exist = merged.get(dedupeKey)
        if (exist) {
          if (t.path && !exist.paths.includes(t.path)) exist.paths.push(t.path)
          return
        }
        const used = Math.max(t.value - usable, 0)
        merged.set(dedupeKey, {
          key: dedupeKey,
          brokerId: t.brokerId,
          paths: t.path ? [t.path] : [],
          total: t.value,
          usable,
          used,
          usage: t.value > 0 ? used / t.value : 0,
        })
      })
      const diskRows = Array.from(merged.values()).sort((a, b) =>
        a.brokerId === b.brokerId ? b.usage - a.usage : a.brokerId.localeCompare(b.brokerId, undefined, { numeric: true }))
      setRows(diskRows)

      // ── 趋势图：逐盘一条线，对齐公共时间轴 ──
      const axisUnix: number[] = buildTimeAxis(startUnix, endUnix, queryStep, { format: (u) => String(u) }).map(Number)
      const fullTimes: string[] = axisUnix.map(u => formatTimeLabel(u, durationHours))
      const spacing = axisUnix.length > 1 ? axisUnix[1] - axisUnix[0] : 0
      const seriesList: MultiLineSeries[] = []
      extractDiskSeriesRaw(r['diskUsage']).forEach(d => {
        if (selectedBroker !== 'all' && d.brokerId !== selectedBroker) return
        const times: string[] = []
        const values: number[] = []
        d.series.times.forEach((t, i) => {
          const idx = nearestIndexInSorted(axisUnix, t, spacing / 2)
          if (idx >= 0) {
            times.push(fullTimes[idx])
            // 图表用百分制（0–100）：原始 gauge 为 0–1 使用率，
            // 若直接入图会出现 Y 轴 0.4 挂 '%' 单位的口径错位（2026-12-18 修复）
            values.push(d.series.values[i] * 100)
          }
        })
        if (times.length > 0) {
          seriesList.push({ name: `B${d.brokerId} ${d.path}`, times, values })
        }
      })
      setTrend(seriesList)
      setLoaded(true)
    } catch (error) {
      console.error('Failed to load disk capacity data', error)
      setLoaded(true)
    } finally {
      setLoading(false)
    }
  }, [cluster, selectedBroker, getTimeRange])

  const { run: guardLoad } = useAsyncLoad()
  const reload = useCallback(() => guardLoad(loadDiskData), [guardLoad, loadDiskData])
  useAutoRefresh(reload, { enabled: active && Boolean(cluster) })

  useEffect(() => {
    if (active && cluster) void reload()
  }, [active, cluster?.cluster_id, selectedBroker, quickRange, timeRange, customRange, reload])

  const columns: ColumnsType<DiskRow> = [
    { title: 'Broker', dataIndex: 'brokerId', width: 80, render: (v) => <span className="mono">{v}</span> },
    {
      title: '数据目录', dataIndex: 'paths', width: 260,
      render: (paths: string[]) => (
        <span className="mono" style={{ fontSize: 12 }}>{paths.length > 0 ? paths.join('、') : '-'}</span>
      ),
    },
    { title: '总容量', dataIndex: 'total', width: 100, render: (v) => formatBytesForChart(v) },
    { title: '已用', dataIndex: 'used', width: 100, render: (v) => formatBytesForChart(v) },
    { title: '可用', dataIndex: 'usable', width: 100, render: (v) => formatBytesForChart(v) },
    {
      title: '使用率（80% 预警 / 90% 严重）', dataIndex: 'usage', width: 220,
      render: (u: number) => (
        <Progress
          percent={Number((u * 100).toFixed(1))}
          size="small"
          strokeColor={usageColor(u)}
          format={(p) => `${p}%`}
        />
      ),
    },
  ]

  // 趋势图：序列已是百分制，Y 轴固定 0–100，tooltip 不再乘 100
  const trendOption = createMultiLineChartOption('', trend, '%', (v) => v.toFixed(1) + '%')
  trendOption.yAxis = { ...trendOption.yAxis, min: 0, max: 100 }

  return (
    <div style={{ marginBottom: 20 }}>
      <SectionTitle title="磁盘容量（日志目录）" />
      <Spin spinning={loading && !loaded}>
        {rows.length > 0 ? (
          <>
            <Table
              rowKey="key"
              columns={columns}
              dataSource={rows}
              size="small"
              pagination={false}
              style={{ marginBottom: 12 }}
            />
            <div className="bento-card"><div className="bento-card-inner">
              <SectionTitle title="磁盘使用率趋势" />
              <EChartsReact
                echarts={echarts}
                key={`disk-trend-${selectedBroker}-${quickRange}`}
                option={trendOption}
                style={{ height: 240 }}
                notMerge={true}
              />
            </div></div>
          </>
        ) : loaded ? (
          <Alert
            type="info"
            showIcon
            message="磁盘容量未采集"
            description="磁盘水位来自 DescribeLogDirs v4（需 broker Kafka ≥ 3.3）并由新版 collector 上报。老版本集群无此数据，巡检中磁盘项标记为「未评估」，不影响其余项计分。"
          />
        ) : null}
      </Spin>
    </div>
  )
}

export default React.memo(BrokerDiskCapacity)