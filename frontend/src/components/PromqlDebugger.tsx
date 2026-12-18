import { useState, useEffect, useCallback } from 'react'
import { Drawer, Table, Input, Button, Space, Tag, Typography, Tooltip, Alert, Spin } from 'antd'
import { BugOutlined, QuestionCircleOutlined, ReloadOutlined } from '@ant-design/icons'
import { metricsAPI } from '../services/metrics'
import type { PromqlRegistryEntry } from '../services/metrics'

/**
 * PromqlDebugger —— PromQL 只读调试视图（2026-12-18 重写）
 *
 * V2 白名单迁移后，PromQL 由服务端注册表生成（REQ-B1 禁止任意透传），
 * 原「q() 收集默认 PromQL + localStorage 覆写」机制已失效（面板空白、编辑不生效）。
 * 现改为：打开时拉取服务端注册表视图接口，按当前集群/broker/topic/group 上下文
 * 展示真实渲染的 PromQL，只读 + 复制，与实际执行的查询同源（BuildQuery 同一入口）。
 */

interface PromqlDebuggerProps {
  open: boolean
  onClose: () => void
  clusterId?: number
  /** 'all' 或省略 = 聚合模式（不带 broker 过滤） */
  broker?: string
  topic?: string
  group?: string
  /** 查询 key（或去前缀 id）→ 图表/卡片名称 */
  labelMap?: Record<string, string>
}

const kindTag: Record<string, { color: string; text: string }> = {
  range: { color: 'blue', text: '范围' },
  instant: { color: 'green', text: '即时' },
  both: { color: 'purple', text: '单值卡' },
}

export const PromqlDebugger: React.FC<PromqlDebuggerProps> = ({
  open, onClose, clusterId, broker, topic, group, labelMap,
}) => {
  const [entries, setEntries] = useState<PromqlRegistryEntry[]>([])
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const [searchText, setSearchText] = useState('')

  const load = useCallback(async () => {
    if (!clusterId) return
    setLoading(true)
    setError(null)
    try {
      const res = await metricsAPI.getPromqlRegistry({
        cluster_id: clusterId,
        broker: broker && broker !== 'all' ? broker : undefined,
        topic: topic || undefined,
        group: group || undefined,
      })
      setEntries(res.data.entries || [])
    } catch (e: any) {
      setError(e?.response?.data?.error || '加载注册表失败')
    } finally {
      setLoading(false)
    }
  }, [clusterId, broker, topic, group])

  useEffect(() => {
    if (open) void load()
  }, [open, load])

  const labelOf = (key: string) => labelMap?.[key] || labelMap?.[key.split('.').pop() || ''] || ''

  const dataSource = entries
    .filter(e => {
      if (!searchText) return true
      const s = searchText.toLowerCase()
      return e.key.toLowerCase().includes(s) || labelOf(e.key).toLowerCase().includes(s) || (e.rendered || e.template).toLowerCase().includes(s)
    })
    .map(e => ({ ...e, label: labelOf(e.key) }))

  return (
    <Drawer
      title={
        <Space>
          <BugOutlined />
          <span>PromQL 调试（只读）</span>
          <Tag>{entries.length} 条</Tag>
        </Space>
      }
      open={open}
      onClose={onClose}
      width={820}
      extra={
        <Button size="small" icon={<ReloadOutlined />} onClick={load} loading={loading}>刷新</Button>
      }
    >
      <Alert
        type="info"
        showIcon
        style={{ marginBottom: 12 }}
        message="白名单模式：PromQL 由服务端注册表生成，此处为实际执行查询的只读视图"
        description={
          clusterId
            ? `当前上下文：集群 ${clusterId}${broker && broker !== 'all' ? ` · Broker ${broker}` : ' · 全部 Broker'}${topic ? ` · Topic ${topic}` : ''}${group ? ` · 消费组 ${group}` : ''}。点击文本可复制。`
            : '请先选择集群。'
        }
      />
      <Input
        placeholder="搜索 key / 名称 / PromQL..."
        value={searchText}
        onChange={e => setSearchText(e.target.value)}
        style={{ marginBottom: 12, width: 320 }}
        allowClear
      />
      {error && <Alert type="error" message={error} style={{ marginBottom: 12 }} />}
      <Spin spinning={loading}>
        <Table
          size="small"
          rowKey="key"
          dataSource={dataSource}
          pagination={false}
          scroll={{ y: 'calc(100vh - 320px)' }}
          columns={[
            {
              title: 'Key',
              dataIndex: 'key',
              width: 190,
              render: (key: string, record: any) => (
                <Space size={4}>
                  <Typography.Text strong style={{ fontSize: 11 }}>{key}</Typography.Text>
                  {record.label && (
                    <Tooltip title={record.label}>
                      <QuestionCircleOutlined style={{ color: '#999', cursor: 'help' }} />
                    </Tooltip>
                  )}
                </Space>
              ),
            },
            {
              title: 'PromQL（服务端渲染）',
              render: (_: unknown, record: PromqlRegistryEntry) => (
                <>
                  <Typography.Paragraph
                    copyable={{ text: record.rendered || record.template }}
                    code
                    style={{ fontFamily: 'monospace', fontSize: 11, margin: 0, padding: '4px 8px', borderRadius: 4 }}
                  >
                    {record.rendered || record.template}
                  </Typography.Paragraph>
                  {record.missing_args && record.missing_args.length > 0 && (
                    <Typography.Text type="warning" style={{ fontSize: 11 }}>
                      需选择 {record.missing_args.join('/')} 后渲染（当前展示模板）
                    </Typography.Text>
                  )}
                </>
              ),
            },
            {
              title: '类型',
              width: 110,
              render: (_: unknown, record: PromqlRegistryEntry) => {
                const k = kindTag[record.kind] || { color: 'default', text: record.kind }
                return (
                  <Space size={4}>
                    <Tag color={k.color} style={{ fontSize: 10 }}>{k.text}</Tag>
                    {record.rate_window && <Tag style={{ fontSize: 10 }}>rate {record.rate_window}</Tag>}
                  </Space>
                )
              },
            },
          ]}
        />
      </Spin>
    </Drawer>
  )
}

/**
 * DebugButton - 页面上的调试按钮
 */
export const PromqlDebugButton: React.FC<{ onClick: () => void }> = ({ onClick }) => (
  <Tooltip title="查看服务端实际执行的 PromQL（只读）">
    <Button size="small" icon={<BugOutlined />} onClick={onClick}>
      PromQL 调试
    </Button>
  </Tooltip>
)