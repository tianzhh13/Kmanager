import { useState, useEffect, useCallback, useRef } from 'react'
import {
  Card, Table, Tag, Button, Space, Drawer, message, Dropdown, Tooltip, Typography, Empty, Spin,
} from 'antd'
import {
  ReloadOutlined, PlayCircleOutlined, DownloadOutlined, EyeOutlined, SafetyCertificateOutlined,
} from '@ant-design/icons'
import type { ColumnsType } from 'antd/es/table'
import { useAppSelector } from '../store/hooks'
import {
  inspectionAPI,
  type InspectionReport,
  type InspectionClusterResult,
  type InspectionItemResult,
} from '../services/inspection'

const { Text } = Typography

// 分级标签颜色（与巡检口径 OK/WARN/CRIT 对齐）
const gradeColor: Record<string, string> = {
  OK: 'green',
  WARN: 'orange',
  CRIT: 'red',
  UNGRADED: 'default',
  INSUFFICIENT: 'default',
}

const gradeText: Record<string, string> = {
  OK: '健康',
  WARN: '亚健康',
  CRIT: '不健康',
  UNGRADED: '数据不足',
  INSUFFICIENT: '数据不足',
}

const levelColor: Record<string, string> = {
  OK: 'green',
  WARN: 'orange',
  CRIT: 'red',
  UNEVALUATED: 'default',
}

const GradeTag: React.FC<{ grade: string }> = ({ grade }) => (
  <Tag color={gradeColor[grade] || 'default'}>
    {grade}{gradeText[grade] ? ` · ${gradeText[grade]}` : ''}
  </Tag>
)

const InspectionReportPage: React.FC = () => {
  const { user } = useAppSelector((state) => state.auth)
  const isSuperAdmin = user?.role === 'super_admin'

  const [reports, setReports] = useState<InspectionReport[]>([])
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(20)
  const [loading, setLoading] = useState(false)
  const [running, setRunning] = useState(false)
  const [triggering, setTriggering] = useState(false)

  // 详情抽屉
  const [detailOpen, setDetailOpen] = useState(false)
  const [detailReport, setDetailReport] = useState<InspectionReport | null>(null)
  const [clusters, setClusters] = useState<InspectionClusterResult[]>([])
  const [detailLoading, setDetailLoading] = useState(false)
  const [itemsMap, setItemsMap] = useState<Record<number, InspectionItemResult[]>>({})
  const [itemsLoading, setItemsLoading] = useState<Record<number, boolean>>({})

  const pollRef = useRef<ReturnType<typeof setInterval> | null>(null)

  const fetchList = useCallback(async (p = page, ps = pageSize, silent = false) => {
    if (!silent) setLoading(true)
    try {
      const res = await inspectionAPI.list({ page: p, page_size: ps })
      setReports(res.data.reports || [])
      setTotal(res.data.total)
      setRunning(res.data.running)
    } catch (error: any) {
      if (!silent) message.error(error?.response?.data?.error || '获取巡检报告失败')
    } finally {
      if (!silent) setLoading(false)
    }
  }, [page, pageSize])

  useEffect(() => {
    fetchList()
  }, [fetchList])

  // 有报告在跑时 5s 轮询刷新
  useEffect(() => {
    const hasRunning = running || reports.some((r) => r.status === 'running')
    if (hasRunning) {
      pollRef.current = setInterval(() => fetchList(page, pageSize, true), 5000)
    }
    return () => {
      if (pollRef.current) clearInterval(pollRef.current)
    }
  }, [running, reports, page, pageSize, fetchList])

  const handleTrigger = async (type: 'quick' | 'deep') => {
    setTriggering(true)
    try {
      const res = await inspectionAPI.trigger(type)
      message.success(`巡检已触发（报告 #${res.data.report_id}），执行中…`)
      fetchList(1, pageSize)
      setPage(1)
    } catch (error: any) {
      message.error(error?.response?.data?.error || '触发巡检失败')
    } finally {
      setTriggering(false)
    }
  }

  const handleExport = async (reportId: number) => {
    try {
      const res = await inspectionAPI.export(reportId)
      const url = window.URL.createObjectURL(new Blob([res.data]))
      const a = document.createElement('a')
      a.href = url
      a.download = `kafka-inspection-${reportId}.txt`
      a.click()
      window.URL.revokeObjectURL(url)
    } catch (error: any) {
      message.error(error?.response?.data?.error || '导出失败')
    }
  }

  const openDetail = async (report: InspectionReport) => {
    setDetailOpen(true)
    setDetailReport(report)
    setClusters([])
    setItemsMap({})
    setDetailLoading(true)
    try {
      const res = await inspectionAPI.detail(report.report_id)
      setDetailReport(res.data.report)
      setClusters(res.data.clusters || [])
    } catch (error: any) {
      message.error(error?.response?.data?.error || '获取报告详情失败')
    } finally {
      setDetailLoading(false)
    }
  }

  const loadItems = async (clusterId: number) => {
    if (!detailReport || itemsMap[clusterId]) return
    setItemsLoading((m) => ({ ...m, [clusterId]: true }))
    try {
      const res = await inspectionAPI.clusterItems(detailReport.report_id, clusterId)
      setItemsMap((m) => ({ ...m, [clusterId]: res.data.items || [] }))
    } catch (error: any) {
      message.error(error?.response?.data?.error || '获取巡检项明细失败')
    } finally {
      setItemsLoading((m) => ({ ...m, [clusterId]: false }))
    }
  }

  const columns: ColumnsType<InspectionReport> = [
    { title: '报告', dataIndex: 'report_id', width: 80, render: (v) => `#${v}` },
    {
      title: '类型', dataIndex: 'report_type', width: 90,
      render: (v) => <Tag>{v === 'deep' ? '深巡' : '快巡'}</Tag>,
    },
    {
      title: '触发', dataIndex: 'trigger_type', width: 90,
      render: (v, r) => (v === 'scheduled' ? '定时' : `手动${r.created_by ? ` · ${r.created_by}` : ''}`),
    },
    {
      title: '巡检时间', dataIndex: 'started_at', width: 170,
      render: (v) => (v ? new Date(v).toLocaleString('zh-CN', { hour12: false }) : '-'),
    },
    {
      title: '状态', dataIndex: 'status', width: 90,
      render: (v) =>
        v === 'running' ? <Tag color="processing">执行中</Tag>
          : v === 'failed' ? <Tag color="red">失败</Tag>
            : <Tag color="green">完成</Tag>,
    },
    {
      title: '整体结论', dataIndex: 'overall_grade', width: 140,
      render: (v, r) => (r.status === 'completed' ? <GradeTag grade={v} /> : '-'),
    },
    {
      title: '集群分布', key: 'counts', width: 220,
      render: (_, r) =>
        r.status === 'completed' ? (
          <Space size={4}>
            <Tag color="green">OK {r.ok_count}</Tag>
            <Tag color="orange">WARN {r.warn_count}</Tag>
            <Tag color="red">CRIT {r.crit_count}</Tag>
            {r.ungraded_count > 0 && <Tag>未分级 {r.ungraded_count}</Tag>}
          </Space>
        ) : (
          <Text type="secondary">{r.cluster_count > 0 ? `共 ${r.cluster_count} 个集群` : '-'}</Text>
        ),
    },
    {
      title: '操作', key: 'actions', width: 150, fixed: 'right',
      render: (_, r) => (
        <Space>
          <Button size="small" icon={<EyeOutlined />} onClick={() => openDetail(r)} disabled={r.status === 'running'}>
            详情
          </Button>
          <Tooltip title="导出文本报告（固定模板，可直接进周报）">
            <Button size="small" icon={<DownloadOutlined />} onClick={() => handleExport(r.report_id)} disabled={r.status !== 'completed'} />
          </Tooltip>
        </Space>
      ),
    },
  ]

  const clusterColumns: ColumnsType<InspectionClusterResult> = [
    {
      title: '集群', dataIndex: 'cluster_name',
      render: (v, r) => (
        <Space>
          <Text strong>{v}</Text>
          {r.veto_hit && <Tag color="red">一票否决</Tag>}
        </Space>
      ),
    },
    { title: '分级', dataIndex: 'grade', width: 150, render: (v) => <GradeTag grade={v} /> },
    {
      title: '得分', dataIndex: 'score', width: 100,
      render: (v, r) => (r.grade === 'UNGRADED' ? <Text type="secondary">-</Text> : <Text strong>{v.toFixed(1)}</Text>),
    },
    {
      title: '覆盖率', dataIndex: 'coverage', width: 100,
      render: (v) => `${(v * 100).toFixed(0)}%`,
    },
    {
      title: '已评估项', key: 'evaluated', width: 100,
      render: (_, r) => `${r.evaluated_count}/${r.item_count}`,
    },
    {
      title: '否决项', dataIndex: 'veto_items', width: 200,
      render: (v) => {
        if (!v || v === '[]' || v === 'null') return '-'
        try {
          const keys: string[] = JSON.parse(v)
          return <Text type="danger">{keys.join(', ')}</Text>
        } catch {
          return '-'
        }
      },
    },
  ]

  const itemColumns: ColumnsType<InspectionItemResult> = [
    { title: '维度', dataIndex: 'dimension', width: 130 },
    { title: '巡检项', dataIndex: 'item_name', width: 260 },
    { title: '分值', dataIndex: 'weight', width: 70, render: (v) => (v === 0 ? <Tag>审计</Tag> : v) },
    {
      title: '档位', dataIndex: 'level', width: 110,
      render: (v, r) => (
        <Space size={4}>
          <Tag color={levelColor[v] || 'default'}>{v === 'UNEVALUATED' ? '未评估' : v}</Tag>
          {r.veto && <Tag color="red">否决</Tag>}
        </Space>
      ),
    },
    { title: '得分', dataIndex: 'score', width: 70, render: (v, r) => (r.weight === 0 ? <Text type="secondary">不计分</Text> : r.level === 'UNEVALUATED' ? '-' : v) },
    { title: '结论', dataIndex: 'reason' },
  ]

  return (
    <div style={{ padding: 16 }}>
      <Card
        title={<Space><SafetyCertificateOutlined />巡检报告</Space>}
        extra={
          <Space>
            <Button icon={<ReloadOutlined />} onClick={() => fetchList()} loading={loading}>刷新</Button>
            {isSuperAdmin && (
              <Dropdown
                menu={{
                  items: [
                    { key: 'quick', label: '快速巡检（17 项即时快照）' },
                    { key: 'deep', label: '深度巡检（趋势复核＋8 项审计）' },
                  ],
                  onClick: ({ key }) => handleTrigger(key as 'quick' | 'deep'),
                }}
                disabled={triggering || running}
              >
                <Button type="primary" icon={<PlayCircleOutlined />} loading={triggering} disabled={running}>
                  {running ? '巡检执行中…' : '手动巡检'}
                </Button>
              </Dropdown>
            )}
          </Space>
        }
      >
        <Table
          rowKey="report_id"
          columns={columns}
          dataSource={reports}
          loading={loading}
          size="middle"
          scroll={{ x: 1100 }}
          pagination={{
            current: page,
            pageSize,
            total,
            showSizeChanger: true,
            showTotal: (t) => `共 ${t} 份报告`,
            onChange: (p, ps) => {
              setPage(p)
              setPageSize(ps)
            },
          }}
          locale={{ emptyText: <Empty description="暂无巡检报告（每日 08:00 自动快巡，周一 09:00 深巡，也可手动触发）" /> }}
        />
      </Card>

      <Drawer
        title={detailReport ? `巡检报告 #${detailReport.report_id} · ${detailReport.report_type === 'deep' ? '深巡' : '快巡'}` : '巡检报告'}
        width={1000}
        open={detailOpen}
        onClose={() => setDetailOpen(false)}
        extra={detailReport?.status === 'completed' && (
          <Button icon={<DownloadOutlined />} onClick={() => handleExport(detailReport.report_id)}>导出报告</Button>
        )}
      >
        {detailLoading ? (
          <Spin style={{ display: 'block', margin: '40px auto' }} />
        ) : detailReport ? (
          <>
            <Space style={{ marginBottom: 16 }} wrap>
              <GradeTag grade={detailReport.overall_grade} />
              <Text type="secondary">
                {new Date(detailReport.started_at).toLocaleString('zh-CN', { hour12: false })} ·
                台账口径 {detailReport.cluster_count} 个集群 ·
                OK {detailReport.ok_count} / WARN {detailReport.warn_count} / CRIT {detailReport.crit_count}
                {detailReport.ungraded_count > 0 ? ` / 未分级 ${detailReport.ungraded_count}` : ''}
              </Text>
            </Space>
            {detailReport.status === 'failed' && (
              <Text type="danger" style={{ display: 'block', marginBottom: 12 }}>{detailReport.error_msg}</Text>
            )}
            <Table
              rowKey="cluster_id"
              columns={clusterColumns}
              dataSource={clusters}
              size="small"
              pagination={false}
              expandable={{
                expandedRowRender: (record) => (
                  <Table
                    rowKey="id"
                    columns={itemColumns}
                    dataSource={itemsMap[record.cluster_id] || []}
                    loading={itemsLoading[record.cluster_id]}
                    size="small"
                    pagination={false}
                  />
                ),
                onExpand: (expanded, record) => {
                  if (expanded) loadItems(record.cluster_id)
                },
              }}
            />
            <Text type="secondary" style={{ display: 'block', marginTop: 12, fontSize: 12 }}>
              计分口径：总分 100 扣分制（OK 满分 / WARN 扣半 / CRIT 扣光）；缺数据项未评估并按已评估权重归一化；
              覆盖率 &lt;60% 不予分级；一票否决直接 CRIT；分档 ≥90 OK / 75–89 WARN / &lt;75 CRIT。
              {detailReport.report_type === 'deep' && (
                <>
                  <br />
                  深巡增强：7 项持续性/趋势复核（URP 持续≥30min、Lag 恶化、7 天 broker 抖动、unclean 回看 7d、磁盘 30d 趋势、ISR 6h、错误 1h）；
                  另附 8 项深巡审计（低副本 / 僵尸 Topic / 僵尸消费组 / 迁移卡住 / 删除卡住 / 重启事件 / rebalance 风暴 / 采集质量），只出发现不计分不否决。
                </>
              )}
            </Text>
          </>
        ) : (
          <Empty />
        )}
      </Drawer>
    </div>
  )
}

export default InspectionReportPage