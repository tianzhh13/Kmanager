import { useState, useEffect } from 'react'
import { Modal, Select, Button, message, DatePicker, InputNumber, Tooltip } from 'antd'
import { DownloadOutlined, EyeOutlined, DeleteOutlined } from '@ant-design/icons'
import { auditLogAPI } from '../services/auditLog'
import { SearchBar, LabelTag } from '../components/bento'

const { RangePicker } = DatePicker

// 默认选项＋中文标签映射：实际选项从 /audit-logs/filters 动态拉取（按库内真实数据），
// 语义 action 用中文标签，HTTP 格式 action（如 POST /api/v1/...）原样展示（2026-12-21）
const defaultActionOptions = [
  { label: '登录', value: 'login' },
  { label: '登出', value: 'logout' },
  { label: '创建集群', value: 'create_cluster' },
  { label: '更新集群', value: 'update_cluster' },
  { label: '删除集群', value: 'delete_cluster' },
  { label: '测试连接', value: 'test_connection' },
  { label: '授权集群访问', value: 'grant_cluster_access' },
  { label: '撤销集群访问', value: 'revoke_cluster_access' },
  { label: '创建Topic', value: 'create_topic' },
  { label: '更新Topic', value: 'update_topic' },
  { label: '删除Topic', value: 'delete_topic' },
  { label: '同步Topic', value: 'sync_topics' },
  { label: '创建ACL', value: 'create_acl' },
  { label: '删除ACL', value: 'delete_acl' },
  { label: '批量删除ACL', value: 'batch_delete_acl' },
  { label: '同步ACL', value: 'sync_acls' },
  { label: '创建用户', value: 'create_user' },
  { label: '更新用户', value: 'update_user' },
  { label: '删除用户', value: 'delete_user' },
  { label: '禁用用户', value: 'disable_user' },
  { label: '启用用户', value: 'enable_user' },
  { label: '修改密码', value: 'update_password' },
  { label: '创建SCRAM用户', value: 'create_scram_user' },
  { label: '删除SCRAM用户', value: 'delete_scram_user' },
  { label: '同步SCRAM用户', value: 'sync_scram_users' },
  { label: '分配Topic权限', value: 'assign_topic_permission' },
  { label: '批量分配Topic权限', value: 'batch_assign_topic_permission' },
  { label: '撤销Topic权限', value: 'revoke_topic_permission' },
  { label: '上传Keytab', value: 'upload_keytab' },
  { label: '提交工单', value: 'submit_ticket' },
  { label: '审批通过', value: 'approve_ticket' },
  { label: '审批驳回', value: 'reject_ticket' },
  { label: '撤回工单', value: 'cancel_ticket' },
  { label: '重试工单', value: 'retry_ticket' },
  { label: '查看工单凭证', value: 'view_ticket_credential' },
  { label: '查看监控', value: 'view_metrics' },
  { label: '导出日志', value: 'export_logs' },
  { label: '清理日志', value: 'clean_logs' },
]

const defaultResourceOptions = [
  { label: '用户', value: 'user' },
  { label: '集群', value: 'cluster' },
  { label: 'Topic', value: 'topic' },
  { label: 'ACL', value: 'acl' },
  { label: 'SCRAM用户', value: 'scram_user' },
  { label: 'Topic权限', value: 'topic_permission' },
  { label: '认证', value: 'auth' },
  { label: '监控', value: 'monitor' },
  { label: '审计日志', value: 'audit_log' },
  { label: '巡检', value: 'inspection' },
  { label: '消费组', value: 'consumer_group' },
  { label: '工单', value: 'ticket' },
  { label: '主机映射', value: 'host_mapping' },
  { label: '系统', value: 'system' },
]

const actionLabelMap: Record<string, string> = Object.fromEntries(defaultActionOptions.map(o => [o.value, o.label]))
const resourceLabelMap: Record<string, string> = Object.fromEntries(defaultResourceOptions.map(o => [o.value, o.label]))

// HTTP 格式 action（中间件记录 METHOD + 路由模板）→ 语义中文名，
// 与 login/logout 等语义动作统一展示（2026-12-28）；筛选值仍用原始 action
const httpActionLabels: Record<string, string> = {
  'POST /kmanager/api/v1/auth/login': '登录',
  'POST /kmanager/api/v1/auth/logout': '登出',
  'POST /kmanager/api/v1/auth/refresh': '刷新令牌',
  'GET /kmanager/api/v1/auth/sso/:provider/callback': 'SSO回调',
  'POST /kmanager/api/v1/users': '创建用户',
  'PUT /kmanager/api/v1/users/:id': '更新用户',
  'DELETE /kmanager/api/v1/users/:id': '删除用户',
  'PUT /kmanager/api/v1/users/:id/password': '修改密码',
  'POST /kmanager/api/v1/users/:id/disable': '禁用用户',
  'POST /kmanager/api/v1/users/:id/enable': '启用用户',
  'POST /kmanager/api/v1/clusters': '创建集群',
  'PUT /kmanager/api/v1/clusters/:id': '更新集群',
  'DELETE /kmanager/api/v1/clusters/:id': '删除集群',
  'POST /kmanager/api/v1/clusters/:id/test': '测试连接',
  'POST /kmanager/api/v1/clusters/test-connection': '测试连接(创建前)',
  'POST /kmanager/api/v1/clusters/upload-keytab': '上传Keytab',
  'DELETE /kmanager/api/v1/clusters/upload-keytab': '删除临时Keytab',
  'POST /kmanager/api/v1/clusters/:id/grant': '授权集群访问',
  'POST /kmanager/api/v1/clusters/:id/revoke': '撤销集群访问',
  'POST /kmanager/api/v1/topics': '创建Topic',
  'PUT /kmanager/api/v1/topics/:name/description': '更新Topic描述',
  'DELETE /kmanager/api/v1/topics/:name': '删除Topic',
  'PUT /kmanager/api/v1/topics/:name/config': '更新Topic配置',
  'POST /kmanager/api/v1/topics/sync/:id': '同步Topic',
  'POST /kmanager/api/v1/topics/check-names': 'Topic名称预检',
  'POST /kmanager/api/v1/topics/:name/messages': '查询消息',
  'POST /kmanager/api/v1/acls': '创建ACL',
  'DELETE /kmanager/api/v1/acls/:id': '删除ACL',
  'DELETE /kmanager/api/v1/acls/kafka': '删除Kafka ACL',
  'POST /kmanager/api/v1/acls/batch-delete': '批量删除ACL',
  'POST /kmanager/api/v1/acls/sync/:id': '同步ACL',
  'POST /kmanager/api/v1/scram-users': '创建SCRAM用户',
  'DELETE /kmanager/api/v1/scram-users/:username': '删除SCRAM用户',
  'POST /kmanager/api/v1/scram-users/sync/:id': '同步SCRAM用户',
  'POST /kmanager/api/v1/tickets': '提交工单',
  'POST /kmanager/api/v1/tickets/:id/approve': '审批通过',
  'POST /kmanager/api/v1/tickets/:id/reject': '审批驳回',
  'POST /kmanager/api/v1/tickets/:id/cancel': '撤销工单',
  'POST /kmanager/api/v1/tickets/:id/retry': '重试工单',
  'POST /kmanager/api/v1/tickets/:id/credentials': '领取凭证',
  'DELETE /kmanager/api/v1/consumer-groups/:groupId': '删除消费组',
  'POST /kmanager/api/v1/inspections': '触发巡检',
  'POST /kmanager/api/v1/topic-permissions': '分配Topic权限',
  'POST /kmanager/api/v1/topic-permissions/batch': '批量分配Topic权限',
  'DELETE /kmanager/api/v1/topic-permissions': '撤销Topic权限',
  'POST /kmanager/api/v1/host-mappings': '创建主机映射',
  'PUT /kmanager/api/v1/host-mappings/:id': '更新主机映射',
  'DELETE /kmanager/api/v1/host-mappings/:id': '删除主机映射',
  'GET /kmanager/api/v1/audit-logs/export': '导出日志',
  'DELETE /kmanager/api/v1/audit-logs/clean': '清理日志',
}

// 统一展示名：语义动作 → HTTP 映射 → 原样兜底
const actionLabel = (action: string): string =>
  actionLabelMap[action] || httpActionLabels[action] || action

// 详情 JSON 格式化（缩进美化，解析失败原样返回）
const formatDetails = (details: string): string => {
  if (!details) return '-'
  try {
    return JSON.stringify(JSON.parse(details), null, 2)
  } catch {
    return details
  }
}

interface AuditLog {
  log_id: number
  user_id: number
  username: string
  action: string
  resource: string
  resource_id: string
  details: string
  ip_address: string
  user_agent: string
  status: string
  error_msg?: string
  created_at: string
}

const AuditLogPage: React.FC = () => {
  const [loading, setLoading] = useState(false)
  const [logs, setLogs] = useState<AuditLog[]>([])
  const [total, setTotal] = useState(0)
  const [page, setPage] = useState(1)
  const [pageSize] = useState(20)

  const [username, setUsername] = useState<string>('')
  const [action, setAction] = useState<string>('')
  const [resourceType, setResourceType] = useState<string>('')
  const [status, setStatus] = useState<string>('')
  const [dateRange, setDateRange] = useState<[string, string] | null>(null)

  const [detailVisible, setDetailVisible] = useState(false)
  const [currentLog, setCurrentLog] = useState<AuditLog | null>(null)
  const [cleanLoading, setCleanLoading] = useState(false)

  // 筛选选项动态化：按库内实际存在的 action/resource 生成，修复硬编码选项与
  // HTTP 格式 action 不匹配导致「只能筛出登录类」的问题（2026-12-21）
  const [actionOptions, setActionOptions] = useState(defaultActionOptions)
  const [resourceOptions, setResourceOptions] = useState(defaultResourceOptions)
  useEffect(() => {
    auditLogAPI.filters().then(res => {
      const acts = res.data.actions || []
      const ress = res.data.resources || []
      if (acts.length > 0) setActionOptions(acts.map(a => ({ label: actionLabel(a), value: a })))
      if (ress.length > 0) setResourceOptions(ress.map(r => ({ label: resourceLabelMap[r] || r, value: r })))
    }).catch(() => { /* 拉取失败保留默认选项 */ })
  }, [])

  useEffect(() => {
    loadLogs()
  }, [page, pageSize, username, action, resourceType, status, dateRange])

  const loadLogs = async () => {
    setLoading(true)
    try {
      const params: any = { page, page_size: pageSize }
      if (username) params.username = username
      if (action) params.operation = action
      if (resourceType) params.resource_type = resourceType
      if (status) params.status = status
      if (dateRange) {
        params.start_time = dateRange[0]
        params.end_time = dateRange[1]
      }
      const res = await auditLogAPI.list(params)
      setLogs(res.data.data || [])
      setTotal(res.data.total || 0)
    } catch (error) {
      message.error('加载审计日志失败')
    } finally {
      setLoading(false)
    }
  }

  const handleSearch = (value: string) => {
    setUsername(value)
    setPage(1)
  }

  const handleReset = () => {
    setUsername('')
    setAction('')
    setResourceType('')
    setStatus('')
    setDateRange(null)
    setPage(1)
  }

  const handleDateChange = (_dates: any, dateStrings: [string, string]) => {
    setDateRange(dateStrings[0] ? dateStrings : null)
    setPage(1)
  }

  const handleExport = async (format: 'csv' | 'json') => {
    try {
      const params: any = { format }
      if (username) params.username = username
      if (action) params.operation = action
      if (resourceType) params.resource_type = resourceType
      if (status) params.status = status
      if (dateRange) {
        params.start_time = dateRange[0]
        params.end_time = dateRange[1]
      }
      const res = await auditLogAPI.export(params)
      const blob = new Blob([format === 'json' ? JSON.stringify(res.data, null, 2) : res.data], {
        type: format === 'json' ? 'application/json' : 'text/csv'
      })
      const url = window.URL.createObjectURL(blob)
      const link = document.createElement('a')
      link.href = url
      link.download = `audit_logs_${new Date().toISOString()}.${format}`
      link.click()
      window.URL.revokeObjectURL(url)
      message.success('导出成功')
    } catch (error) {
      message.error('导出失败')
    }
  }

  const showDetail = (log: AuditLog) => {
    setCurrentLog(log)
    setDetailVisible(true)
  }

  const handleClean = () => {
    Modal.confirm({
      title: '清理过期审计日志',
      content: (
        <div>
          <p style={{ marginBottom: 12, color: 'var(--text-2)' }}>将清理指定天数之前的审计日志，此操作不可恢复。</p>
          <InputNumber
            id="cleanDays"
            min={1}
            max={3650}
            defaultValue={180}
            style={{ width: '100%' }}
            addonAfter="天之前"
          />
        </div>
      ),
      onOk: async () => {
        const daysInput = document.getElementById('cleanDays') as HTMLInputElement
        const days = parseInt(daysInput?.value || '180', 10)
        setCleanLoading(true)
        try {
          await auditLogAPI.clean(days)
          message.success(`已清理 ${days} 天前的审计日志`)
          setPage(1)
          loadLogs()
        } catch (error: any) {
          message.error(error?.response?.data?.error || '清理失败')
        } finally {
          setCleanLoading(false)
        }
      },
      okText: '确认清理',
      okButtonProps: { danger: true, loading: cleanLoading },
      cancelText: '取消',
    })
  }

  const getActionColor = (act: string): 'green' | 'orange' | 'red' | 'purple' | 'pink' | 'blue' | 'neutral' => {
    if (act.includes('login')) return 'green'
    if (act.includes('logout')) return 'neutral'
    if (act.includes('approve') || act.includes('submit')) return 'green'
    if (act.includes('reject') || act.includes('clean')) return 'red'
    if (act.includes('create')) return 'green'
    if (act.includes('update') || act.includes('password') || act.includes('description') || act.includes('config')) return 'orange'
    if (act.includes('delete')) return 'red'
    if (act.includes('grant') || act.includes('credential') || act.includes('inspections')) return 'purple'
    if (act.includes('revoke') || act.includes('cancel') || act.includes('disable')) return 'pink'
    if (act.includes('sync') || act.includes('messages') || act.includes('export') || act.includes('test') || act.includes('retry') || act.includes('upload')) return 'blue'
    if (act.includes('enable')) return 'green'
    // HTTP 格式兜底按方法着色
    if (act.startsWith('DELETE ')) return 'red'
    if (act.startsWith('PUT ') || act.startsWith('PATCH ')) return 'orange'
    if (act.startsWith('POST ')) return 'green'
    return 'neutral'
  }

  const gridCols = '150px 80px 280px 70px 60px 65px 1fr 70px'

  const statusOptions = [
    { label: '成功', value: 'success' },
    { label: '失败', value: 'failed' }
  ]

  return (
    <div>
      {/* Header */}
      <div className="page-header">
        <div className="page-header-row">
          <div>
            <h1>审计日志</h1>
            <div className="page-accent-line" />
          </div>
          <div style={{ display: 'flex', gap: 8 }}>
            <button className="bento-action-btn bento-action-btn--danger" style={{ padding: '8px 16px', fontSize: 13 }} onClick={handleClean}>
              <DeleteOutlined /> 清理
            </button>
            <button className="bento-action-btn" style={{ padding: '8px 16px', fontSize: 13 }} onClick={() => handleExport('csv')}>
              <DownloadOutlined /> CSV
            </button>
            <button className="bento-action-btn" style={{ padding: '8px 16px', fontSize: 13 }} onClick={() => handleExport('json')}>
              <DownloadOutlined /> JSON
            </button>
          </div>
        </div>
      </div>

      {/* Filters */}
      <div style={{ display: 'flex', alignItems: 'center', gap: 10, marginBottom: 20, flexWrap: 'wrap' }}>
        <SearchBar value={username} onChange={handleSearch} placeholder="搜索用户名..." style={{ flex: '0 0 220px' }} />
        <Select
          placeholder="操作类型"
          value={action || undefined}
          onChange={(val) => { setAction(val || ''); setPage(1) }}
          style={{ width: 150 }}
          options={actionOptions}
          allowClear
        />
        <Select
          placeholder="资源类型"
          value={resourceType || undefined}
          onChange={(val) => { setResourceType(val || ''); setPage(1) }}
          style={{ width: 120 }}
          options={resourceOptions}
          allowClear
        />
        <Select
          placeholder="状态"
          value={status || undefined}
          onChange={(val) => { setStatus(val || ''); setPage(1) }}
          style={{ width: 100 }}
          options={statusOptions}
          allowClear
        />
        <RangePicker showTime onChange={handleDateChange} />
        <Button onClick={handleReset}>重置</Button>
      </div>

      {/* Table header */}
      <div className="bento-table-header" style={{ gridTemplateColumns: gridCols }}>
        <div>Time</div>
        <div>User</div>
        <div>Action</div>
        <div>Resource</div>
        <div>Res. ID</div>
        <div>Status</div>
        <div>IP Address</div>
        <div style={{ textAlign: 'right' }}>Detail</div>
      </div>

      {/* Table body */}
      <div className="bento-table-body">
        {loading && <div style={{ textAlign: 'center', padding: 48, color: 'var(--text-3)' }}>加载中...</div>}
        {!loading && logs.map(log => (
          <div key={log.log_id} className={`bento-table-row${log.status === 'failed' ? ' bento-table-row--failed' : ''}`} style={{ gridTemplateColumns: gridCols }}>
            <div style={{ fontSize: 12, color: 'var(--text-3)' }}>{new Date(log.created_at).toLocaleString('zh-CN')}</div>
            <div style={{ fontWeight: 700, fontSize: 13 }}>{log.username}</div>
            <div style={{ overflow: 'hidden', maxWidth: '100%' }}>
              <Tooltip title={log.action}>
                <span><LabelTag text={actionLabel(log.action)} color={getActionColor(log.action)} /></span>
              </Tooltip>
            </div>
            <div style={{ fontSize: 12 }}>{log.resource}</div>
            <div style={{ fontSize: 12, fontFamily: 'var(--font-mono)', color: 'var(--text-3)' }}>{log.resource_id}</div>
            <div>
              <LabelTag text={log.status === 'success' ? '成功' : '失败'} color={log.status === 'success' ? 'green' : 'red'} />
            </div>
            <div style={{ fontSize: 12, fontFamily: 'var(--font-mono)', color: 'var(--text-3)' }}>{log.ip_address}</div>
            <div style={{ textAlign: 'right' }}>
              <button className="bento-action-btn" onClick={() => showDetail(log)}>
                <EyeOutlined /> 详情
              </button>
            </div>
          </div>
        ))}
        {!loading && logs.length === 0 && (
          <div style={{ textAlign: 'center', padding: 48, color: 'var(--text-3)' }}>暂无审计日志数据</div>
        )}
      </div>

      {/* Pagination */}
      {total > pageSize && (
        <div className="bento-pagination">
          <span className="bento-pagination-info">
            Showing {(page - 1) * pageSize + 1}-{Math.min(page * pageSize, total)} of {total}
          </span>
          <div className="bento-pagination-buttons">
            <button className="bento-pagination-btn" disabled={page <= 1} onClick={() => setPage(page - 1)}>&larr;</button>
            {Array.from({ length: Math.ceil(total / pageSize) }, (_, i) => i + 1)
              .filter(p => Math.abs(p - page) <= 2)
              .map(p => (
                <button
                  key={p}
                  className={`bento-pagination-btn${p === page ? ' bento-pagination-btn--active' : ''}`}
                  onClick={() => setPage(p)}
                >{p}</button>
              ))}
            <button className="bento-pagination-btn" disabled={page >= Math.ceil(total / pageSize)} onClick={() => setPage(page + 1)}>&rarr;</button>
          </div>
        </div>
      )}

      {/* Detail Modal */}
      <Modal
        title="审计日志详情"
        open={detailVisible}
        onCancel={() => setDetailVisible(false)}
        footer={null}
        width={720}
      >
        {currentLog && (
          <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
            <div style={{ display: 'grid', gridTemplateColumns: '80px 1fr', gap: '8px 16px', fontSize: 13 }}>
              <span style={{ color: 'var(--text-3)' }}>时间</span>
              <span>{new Date(currentLog.created_at).toLocaleString('zh-CN')}</span>
              <span style={{ color: 'var(--text-3)' }}>用户</span>
              <span><strong>{currentLog.username}</strong></span>
              <span style={{ color: 'var(--text-3)' }}>操作</span>
              <span>
                <LabelTag text={actionLabel(currentLog.action)} color={getActionColor(currentLog.action)} />
                <div style={{ fontFamily: 'var(--font-mono)', fontSize: 11, color: 'var(--text-3)', marginTop: 4, wordBreak: 'break-all' }}>{currentLog.action}</div>
              </span>
              <span style={{ color: 'var(--text-3)' }}>资源类型</span>
              <span>{currentLog.resource}</span>
              <span style={{ color: 'var(--text-3)' }}>资源ID</span>
              <span style={{ fontFamily: 'var(--font-mono)' }}>{currentLog.resource_id}</span>
              <span style={{ color: 'var(--text-3)' }}>状态</span>
              <span><LabelTag text={currentLog.status === 'success' ? '成功' : '失败'} color={currentLog.status === 'success' ? 'green' : 'red'} /></span>
              <span style={{ color: 'var(--text-3)' }}>IP地址</span>
              <span style={{ fontFamily: 'var(--font-mono)' }}>{currentLog.ip_address}</span>
              <span style={{ color: 'var(--text-3)' }}>用户代理</span>
              <span style={{ wordBreak: 'break-all' }}>{currentLog.user_agent}</span>
            </div>
            <div style={{ minWidth: 0 }}>
              <div style={{ color: 'var(--text-3)', fontSize: 13, marginBottom: 6 }}>详情</div>
              <pre style={{
                margin: 0, padding: '10px 12px', background: 'rgba(0,0,0,0.03)',
                borderRadius: 'var(--radius-md)', fontSize: 12, fontFamily: 'var(--font-mono)',
                whiteSpace: 'pre-wrap', wordBreak: 'break-all', maxHeight: 360, overflow: 'auto',
              }}>{formatDetails(currentLog.details)}</pre>
            </div>
            {currentLog.error_msg && (
              <div style={{ padding: '10px 12px', background: 'rgba(239,68,68,0.06)', borderRadius: 'var(--radius-md)', fontSize: 13, border: '1px solid rgba(239,68,68,0.15)' }}>
                <span style={{ color: 'var(--text-3)', marginRight: 8 }}>错误信息：</span>
                <span style={{ color: 'var(--color-error)' }}>{currentLog.error_msg}</span>
              </div>
            )}
          </div>
        )}
      </Modal>
    </div>
  )
}

export default AuditLogPage
