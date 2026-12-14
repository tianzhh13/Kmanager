import { useEffect, useState, useMemo, useCallback } from 'react'
import { useSearchParams } from 'react-router-dom'
import { Select, Button, Modal, message, Spin, InputNumber, Tag } from 'antd'
import {
  SyncOutlined, DeleteOutlined, TeamOutlined, ThunderboltOutlined, ClockCircleOutlined,
} from '@ant-design/icons'
import { clusterAPI } from '../services/cluster'
import {
  consumerGroupService,
  ConsumerGroupSummary,
  ConsumerGroupDetail,
  GroupTimeline,
  GroupTimelineEvent,
  StaleGroupInfo,
} from '../services/consumerGroups'
import { StatCard, SearchBar, LabelTag, SectionTitle } from '../components/bento'

interface Cluster {
  cluster_id: number
  cluster_name: string
}

// 组状态机定义（Kafka Group State Machine）
const GROUP_STATES: Record<string, { label: string; color: 'green' | 'orange' | 'blue' | 'neutral' | 'red' | 'pink' }> = {
  Stable: { label: 'Stable', color: 'green' },
  PreparingRebalance: { label: 'PreparingRebalance', color: 'orange' },
  CompletingRebalance: { label: 'CompletingRebalance', color: 'blue' },
  Empty: { label: 'Empty', color: 'neutral' },
  Dead: { label: 'Dead', color: 'red' },
  // KIP-848 新状态
  Assigning: { label: 'Assigning', color: 'orange' },
  Reconciling: { label: 'Reconciling', color: 'blue' },
  Unknown: { label: 'Unknown', color: 'pink' },
}

const EVENT_TYPE_LABELS: Record<string, string> = {
  state_change: '状态迁移',
  rebalance: '重平衡',
  member_change: '成员变更',
  group_created: '组创建',
  group_deleted: '组清理',
}

function formatTime(v: string | null | undefined): string {
  if (!v) return '—'
  const d = new Date(v)
  if (isNaN(d.getTime())) return '—'
  return d.toLocaleString('zh-CN', { hour12: false })
}

function timeAgo(v: string | null | undefined): string {
  if (!v) return '—'
  const d = new Date(v)
  if (isNaN(d.getTime())) return '—'
  const sec = Math.floor((Date.now() - d.getTime()) / 1000)
  if (sec < 60) return `${sec} 秒前`
  if (sec < 3600) return `${Math.floor(sec / 60)} 分钟前`
  if (sec < 86400) return `${Math.floor(sec / 3600)} 小时前`
  return `${Math.floor(sec / 86400)} 天前`
}

const PAGE_SIZE = 20

const ConsumerGroups: React.FC = () => {
  const [searchParams, setSearchParams] = useSearchParams()
  const [clusters, setClusters] = useState<Cluster[]>([])
  const [selectedClusterId, setSelectedClusterId] = useState<number | null>(() => {
    const cid = searchParams.get('clusterId')
    return cid ? parseInt(cid) : null
  })

  const [loading, setLoading] = useState(false)
  const [groups, setGroups] = useState<ConsumerGroupSummary[]>([])
  const [searchText, setSearchText] = useState('')
  const [stateFilter, setStateFilter] = useState<string>('all')
  const [page, setPage] = useState(1)

  // 详情抽屉
  const [detailGroup, setDetailGroup] = useState<string | null>(null)
  const [detail, setDetail] = useState<ConsumerGroupDetail | null>(null)
  const [detailLoading, setDetailLoading] = useState(false)

  // 时间线
  const [timeline, setTimeline] = useState<GroupTimeline | null>(null)
  const [timelineDays, setTimelineDays] = useState(7)

  // 僵尸组
  const [staleDays, setStaleDays] = useState(7)
  const [staleModalVisible, setStaleModalVisible] = useState(false)
  const [staleGroups, setStaleGroups] = useState<StaleGroupInfo[]>([])
  const [staleLoading, setStaleLoading] = useState(false)

  // 同步 selectedClusterId 到 URL
  useEffect(() => {
    if (selectedClusterId) {
      const params = new URLSearchParams(searchParams)
      params.set('clusterId', String(selectedClusterId))
      setSearchParams(params, { replace: true })
    }
  }, [selectedClusterId])

  const loadClusters = useCallback(async () => {
    try {
      const res = await clusterAPI.list(1, 100)
      const clusterList: Cluster[] = res.data || []
      setClusters(clusterList)
      const cid = searchParams.get('clusterId')
      if (cid && clusterList.find((c) => c.cluster_id === parseInt(cid))) {
        setSelectedClusterId(parseInt(cid))
      } else if (clusterList.length > 0 && !selectedClusterId) {
        setSelectedClusterId(clusterList[0].cluster_id)
      }
    } catch (err) {
      message.error('加载集群列表失败')
    }
  }, [])

  const loadGroups = useCallback(async () => {
    if (!selectedClusterId) return
    setLoading(true)
    try {
      const data = await consumerGroupService.list(selectedClusterId)
      setGroups(data)
    } catch (error: any) {
      message.error(error?.response?.data?.error || '获取消费组失败')
    } finally {
      setLoading(false)
    }
  }, [selectedClusterId])

  useEffect(() => { loadClusters() }, [loadClusters])
  useEffect(() => { loadGroups() }, [loadGroups])

  // 筛选 + 分页
  const filtered = useMemo(() => {
    let list = groups
    if (stateFilter !== 'all') {
      list = list.filter((g) => g.state === stateFilter)
    }
    if (searchText) {
      const kw = searchText.toLowerCase()
      list = list.filter((g) => g.group_id.toLowerCase().includes(kw) || (g.topics || []).some((t) => t.toLowerCase().includes(kw)))
    }
    return list
  }, [groups, stateFilter, searchText])

  const totalPages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE))
  const paged = filtered.slice((page - 1) * PAGE_SIZE, page * PAGE_SIZE)
  useEffect(() => { if (page > totalPages) setPage(1) }, [page, totalPages])

  // 统计
  const stats = useMemo(() => {
    const byState: Record<string, number> = {}
    let staticMembers = 0
    let recentRebalances = 0
    for (const g of groups) {
      byState[g.state || 'Unknown'] = (byState[g.state || 'Unknown'] || 0) + 1
      staticMembers += g.static_member_count || 0
      recentRebalances += g.recent_rebalance_count || 0
    }
    return { byState, staticMembers, recentRebalances }
  }, [groups])

  // 详情 + 时间线
  const openDetail = useCallback(async (groupId: string) => {
    if (!selectedClusterId) return
    setDetailGroup(groupId)
    setDetailLoading(true)
    setDetail(null)
    setTimeline(null)
    try {
      const [d, t] = await Promise.all([
        consumerGroupService.get(groupId, selectedClusterId),
        consumerGroupService.timeline(groupId, selectedClusterId, timelineDays).catch(() => null),
      ])
      setDetail(d)
      setTimeline(t)
    } catch (error: any) {
      message.error(error?.response?.data?.error || '获取消费组详情失败')
      setDetailGroup(null)
    } finally {
      setDetailLoading(false)
    }
  }, [selectedClusterId, timelineDays])

  const reloadTimeline = useCallback(async (days: number) => {
    if (!selectedClusterId || !detailGroup) return
    setTimelineDays(days)
    try {
      setTimeline(await consumerGroupService.timeline(detailGroup, selectedClusterId, days))
    } catch {
      // 时间线加载失败不阻断详情展示
    }
  }, [selectedClusterId, detailGroup])

  // 僵尸组
  const loadStale = useCallback(async () => {
    setStaleLoading(true)
    try {
      setStaleGroups(await consumerGroupService.stale(selectedClusterId, staleDays))
    } catch (error: any) {
      message.error(error?.response?.data?.error || '获取僵尸组失败')
    } finally {
      setStaleLoading(false)
    }
  }, [selectedClusterId, staleDays])

  const handleDeleteGroup = (groupId: string) => {
    if (!selectedClusterId) return
    Modal.confirm({
      title: '清理消费组',
      content: (
        <div>
          <p>确定要清理消费组 <code>{groupId}</code> 吗？</p>
          <p style={{ fontSize: 12, color: 'var(--text-3)' }}>
            将删除该组已提交的全部 offset；仅 Empty 状态组可清理（活跃组会被 Kafka 拒绝）。
          </p>
        </div>
      ),
      okButtonProps: { danger: true },
      onOk: async () => {
        try {
          await consumerGroupService.remove(groupId, selectedClusterId)
          message.success(`消费组 ${groupId} 已清理`)
          loadGroups()
        } catch (error: any) {
          message.error(error?.response?.data?.error || '清理失败')
        }
      },
    })
  }

  const deleteStaleGroup = (group: StaleGroupInfo) => {
    if (!selectedClusterId) return
    Modal.confirm({
      title: '清理僵尸组',
      content: (
        <div>
          <p>确定要清理僵尸组 <code>{group.group_id}</code>（闲置 {group.idle_days.toFixed(1)} 天）吗？</p>
          <p style={{ fontSize: 12, color: 'var(--text-3)' }}>将删除该组已提交的 offset，释放 __consumer_offsets 空间。</p>
        </div>
      ),
      okButtonProps: { danger: true },
      onOk: async () => {
        try {
          await consumerGroupService.remove(group.group_id, group.cluster_id)
          message.success(`僵尸组 ${group.group_id} 已清理`)
          loadStale()
        } catch (error: any) {
          message.error(error?.response?.data?.error || '清理失败')
        }
      },
    })
  }

  const clusterSelect = (
    <Select
      showSearch
      value={selectedClusterId ?? undefined}
      loading={clusters.length === 0}
      style={{ width: 200 }}
      placeholder="选择集群"
      onChange={(v) => { setSelectedClusterId(v); setPage(1); setDetailGroup(null) }}
      optionFilterProp="label"
      filterOption={(input, option) =>
        (option?.label ?? '').toString().toLowerCase().includes(input.toLowerCase())
      }
      options={clusters.map((c) => ({ value: c.cluster_id, label: c.cluster_name }))}
    />
  )

  return (
    <div>
      <div className="page-header">
        <div className="page-header-row">
          <div>
            <h1>消费组管理</h1>
            <div className="page-accent-line" />
          </div>
          <div style={{ display: 'flex', gap: 10, alignItems: 'center' }}>
            {clusterSelect}
            <Button icon={<SyncOutlined />} onClick={loadGroups} loading={loading}>刷新</Button>
            <Button
              icon={<ClockCircleOutlined />}
              onClick={() => { setStaleModalVisible(true); loadStale() }}
            >
              僵尸组识别
            </Button>
          </div>
        </div>
      </div>

      {/* 统计卡片 */}
      <div className="bento-grid consumer-groups-stat-grid">
        <StatCard label="消费组总数" value={groups.length} icon={<TeamOutlined />} />
        <StatCard label="Stable（正常）" value={stats.byState['Stable'] ?? 0} />
        <StatCard
          label="重平衡中"
          value={(stats.byState['PreparingRebalance'] || 0) + (stats.byState['CompletingRebalance'] || 0)}
          valueColor={(stats.byState['PreparingRebalance'] || 0) + (stats.byState['CompletingRebalance'] || 0) > 0 ? 'var(--color-warning, #d97706)' : undefined}
        />
        <StatCard label="静态成员（KIP-345）" value={stats.staticMembers} />
        <StatCard
          label="近 1h 重平衡次数"
          value={stats.recentRebalances}
          valueColor={stats.recentRebalances > 5 ? 'var(--color-error, #ef4444)' : undefined}
          subtitle="频繁 rebalance 是故障信号"
        />
      </div>

      {/* 筛选栏 */}
      <div style={{ display: 'flex', gap: 10, marginBottom: 14, alignItems: 'center', flexWrap: 'wrap' }}>
        <SearchBar
          placeholder="搜索消费组 / Topic"
          value={searchText}
          onChange={(v) => { setSearchText(v); setPage(1) }}
          style={{ width: 280 }}
        />
        <Select
          value={stateFilter}
          style={{ width: 200 }}
          onChange={(v) => { setStateFilter(v); setPage(1) }}
          options={[
            { value: 'all', label: '全部状态' },
            ...Object.entries(GROUP_STATES).map(([k, v]) => ({ value: k, label: v.label })),
          ]}
        />
        <span style={{ fontSize: 12, color: 'var(--text-3)' }}>{filtered.length} / {groups.length} 个组</span>
      </div>

      {/* 组列表 */}
      <Spin spinning={loading}>
        <div className="bento-table-body">
          <div className="bento-table-header" style={{ gridTemplateColumns: 'minmax(160px,2fr) 130px 90px 100px 110px 140px 140px 150px 120px' }}>
            <div>消费组</div>
            <div>状态</div>
            <div>成员</div>
            <div>静态成员</div>
            <div>Total Lag</div>
            <div>最后提交 Offset</div>
            <div>最后采集时间</div>
            <div>重平衡（1h / 累计）</div>
            <div>操作</div>
          </div>
          {paged.length === 0 && !loading ? (
            <div className="bento-table-row" style={{ display: 'block', textAlign: 'center', color: 'var(--text-3)', padding: 40, fontSize: 13 }}>
              {groups.length === 0 ? '该集群暂无消费组' : '没有符合筛选条件的消费组'}
            </div>
          ) : paged.map((g) => (
            <div key={g.group_id} className="bento-table-row" style={{ gridTemplateColumns: 'minmax(160px,2fr) 130px 90px 100px 110px 140px 140px 150px 120px' }}>
              <div className="bento-table-cell-wrap" style={{ fontWeight: 600 }}>
                {g.group_id}
                {g.topics?.length > 0 && (
                  <div style={{ fontSize: 11, color: 'var(--text-3)', fontWeight: 400, marginTop: 2 }}>
                    {g.topics.slice(0, 2).join(', ')}{g.topics.length > 2 ? ` +${g.topics.length - 2}` : ''}
                  </div>
                )}
              </div>
              <div>
                <LabelTag
                  text={GROUP_STATES[g.state]?.label ?? g.state ?? 'Unknown'}
                  color={GROUP_STATES[g.state]?.color ?? 'pink'}
                />
              </div>
              <div>{g.member_count}</div>
              <div>{g.static_member_count > 0 ? <Tag color="purple">{g.static_member_count}</Tag> : '0'}</div>
              <div style={{ color: g.total_lag > 1000 ? 'var(--color-error, #ef4444)' : undefined }}>
                {g.total_lag?.toLocaleString?.() ?? g.total_lag}
              </div>
              <div title={g.last_offset_update_at ?? ''}>{timeAgo(g.last_offset_update_at)}</div>
              <div title={g.last_seen_at ?? ''}>{timeAgo(g.last_seen_at)}</div>
              <div style={{ color: (g.recent_rebalance_count || 0) > 3 ? 'var(--color-error, #ef4444)' : (g.recent_rebalance_count || 0) > 0 ? 'var(--color-warning, #d97706)' : undefined }}>
                {g.recent_rebalance_count ?? 0} / {g.rebalance_count ?? 0}
              </div>
              <div style={{ display: 'flex', gap: 6 }}>
                <button className="bento-action-btn bento-action-btn--primary" onClick={() => openDetail(g.group_id)}>
                  详情
                </button>
                {(g.state === 'Empty' || g.state === 'Dead') && (
                  <button className="bento-action-btn bento-action-btn--danger" onClick={() => handleDeleteGroup(g.group_id)}>
                    清理
                  </button>
                )}
              </div>
            </div>
          ))}
        </div>

        {/* 分页 */}
        {filtered.length > PAGE_SIZE && (
          <div style={{ display: 'flex', justifyContent: 'center', gap: 6, marginTop: 16, alignItems: 'center' }}>
            <button className="bento-pagination-btn" disabled={page <= 1} onClick={() => setPage(page - 1)}>上一页</button>
            <span style={{ fontSize: 12, color: 'var(--text-3)' }}>{page} / {totalPages}</span>
            <button className="bento-pagination-btn" disabled={page >= totalPages} onClick={() => setPage(page + 1)}>下一页</button>
          </div>
        )}
      </Spin>

      {/* 组详情 Modal */}
      <Modal
        title={detailGroup ? `消费组详情 - ${detailGroup}` : '消费组详情'}
        open={!!detailGroup}
        footer={null}
        onCancel={() => setDetailGroup(null)}
        width={900}
      >
        <Spin spinning={detailLoading}>
          {detail && (
            <div>
              {/* 状态与时间线摘要 */}
              <div style={{ display: 'flex', gap: 14, flexWrap: 'wrap', marginBottom: 16, alignItems: 'center' }}>
                <LabelTag text={GROUP_STATES[detail.state]?.label ?? detail.state} color={GROUP_STATES[detail.state]?.color ?? 'pink'} />
                <span style={{ fontSize: 12, color: 'var(--text-3)' }}>{detail.protocol_type}{detail.protocol ? ` / ${detail.protocol}` : ''}</span>
                <span style={{ fontSize: 12, color: 'var(--text-3)' }}>成员 {detail.members.length}</span>
              </div>
              <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(160px, 1fr))', gap: 10, marginBottom: 18 }}>
                <div style={{ background: 'var(--brand-soft)', borderRadius: 10, padding: '10px 14px' }}>
                  <div style={{ fontSize: 11, color: 'var(--text-3)' }}>最后提交 Offset</div>
                  <div style={{ fontSize: 13, fontWeight: 600, marginTop: 2 }}>{formatTime(detail.last_offset_update_at)}</div>
                </div>
                <div style={{ background: 'var(--brand-soft)', borderRadius: 10, padding: '10px 14px' }}>
                  <div style={{ fontSize: 11, color: 'var(--text-3)' }}>最后采集时间</div>
                  <div style={{ fontSize: 13, fontWeight: 600, marginTop: 2 }}>{formatTime(detail.last_seen_at)}</div>
                </div>
                <div style={{ background: 'var(--brand-soft)', borderRadius: 10, padding: '10px 14px' }}>
                  <div style={{ fontSize: 11, color: 'var(--text-3)' }}>最后重平衡</div>
                  <div style={{ fontSize: 13, fontWeight: 600, marginTop: 2 }}>{formatTime(detail.last_rebalance_at)}</div>
                </div>
                <div style={{ background: 'var(--brand-soft)', borderRadius: 10, padding: '10px 14px' }}>
                  <div style={{ fontSize: 11, color: 'var(--text-3)' }}>累计重平衡</div>
                  <div style={{ fontSize: 13, fontWeight: 600, marginTop: 2 }}>{detail.rebalance_count ?? 0} 次</div>
                </div>
              </div>

              {/* 状态机可视化 */}
              <SectionTitle title="组状态机" />
              <div style={{ display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap', marginBottom: 18, padding: '4px 0' }}>
                {(['Empty', 'PreparingRebalance', 'CompletingRebalance', 'Stable'] as const).map((s, i, arr) => (
                  <span key={s} style={{ display: 'inline-flex', alignItems: 'center', gap: 8 }}>
                    <span
                      style={{
                        padding: '4px 12px',
                        borderRadius: 999,
                        fontSize: 12,
                        fontWeight: 700,
                        border: `1.5px solid ${detail.state === s ? 'var(--brand)' : 'var(--border)'}`,
                        background: detail.state === s ? 'var(--brand-soft)' : 'var(--card)',
                        color: detail.state === s ? 'var(--brand)' : 'var(--text-2)',
                      }}
                    >
                      {s}
                    </span>
                    {i < arr.length - 1 && <span style={{ color: 'var(--text-3)', fontSize: 12 }}>→</span>}
                  </span>
                ))}
                <span style={{ fontSize: 11, color: 'var(--text-3)', marginLeft: 6 }}>
                  Empty →(成员加入)→ PreparingRebalance →(分配方案)→ CompletingRebalance →(开始消费)→ Stable；频繁往返于 Preparing/Completing 即重平衡风暴
                </span>
              </div>

              {/* 成员列表 */}
              <SectionTitle title="组成员" />
              {detail.members.length === 0 ? (
                <div style={{ textAlign: 'center', color: 'var(--text-3)', padding: 24, fontSize: 13 }}>该组当前无成员（Empty）</div>
              ) : (
                <table className="bento-table" style={{ marginBottom: 18 }}>
                  <thead>
                    <tr>
                      <th style={{ width: 90 }}>成员</th>
                      <th>Client ID</th>
                      <th>Host</th>
                      <th style={{ width: 100 }}>成员类型</th>
                      <th>分配到的分区</th>
                    </tr>
                  </thead>
                  <tbody>
                    {detail.members.map((m) => (
                      <tr key={m.member_id}>
                        <td title={`member_id: ${m.member_id}`}>{m.member_id.slice(0, 8)}…</td>
                        <td>{m.client_id}</td>
                        <td>{m.client_host}</td>
                        <td>
                          {m.is_static ? (
                            <LabelTag text="静态" color="purple" />
                          ) : (
                            <LabelTag text="动态" color="neutral" />
                          )}
                        </td>
                        <td className="bento-table-cell-wrap">
                          {(m.assignment || []).length === 0 ? (
                            <span style={{ color: 'var(--text-3)' }}>未分配</span>
                          ) : m.assignment.map((a) => (
                            <Tag key={`${a.topic}-${a.partition}`} style={{ fontSize: 11, marginBottom: 2 }}>
                              {a.topic}[{a.partition}]
                            </Tag>
                          ))}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}

              {/* 状态机时间线（采集事件） */}
              <SectionTitle title={`状态机时间线（近 ${timelineDays} 天）`} />
              <div style={{ marginBottom: 10 }}>
                <Select
                  size="small"
                  value={timelineDays}
                  style={{ width: 110 }}
                  onChange={reloadTimeline}
                  options={[1, 7, 14, 30].map((d) => ({ value: d, label: `${d} 天` }))}
                />
              </div>
              {!timeline || timeline.events.length === 0 ? (
                <div style={{ textAlign: 'center', color: 'var(--text-3)', padding: 20, fontSize: 13 }}>
                  暂无事件（采集器运行一段时间后，状态迁移/重平衡事件会在此展示）
                </div>
              ) : (
                <div style={{ maxHeight: 260, overflowY: 'auto', border: '1px solid var(--border)', borderRadius: 10, padding: '6px 12px' }}>
                  {timeline.events.map((e: GroupTimelineEvent, i) => (
                    <div key={i} style={{ display: 'flex', gap: 10, padding: '7px 2px', borderBottom: i < timeline.events.length - 1 ? '1px solid var(--border)' : 'none', alignItems: 'center' }}>
                      <ThunderboltOutlined style={{ color: e.event_type === 'rebalance' ? 'var(--color-error, #ef4444)' : 'var(--text-3)' }} />
                      <span style={{ fontSize: 12, color: 'var(--text-3)', whiteSpace: 'nowrap' }}>{formatTime(e.created_at)}</span>
                      <LabelTag
                        text={EVENT_TYPE_LABELS[e.event_type] ?? e.event_type}
                        color={e.event_type === 'rebalance' ? 'red' : e.event_type === 'group_created' ? 'green' : e.event_type === 'group_deleted' ? 'orange' : 'blue'}
                      />
                      <span style={{ fontSize: 12, color: 'var(--text-2)' }}>
                        {e.from_state && e.to_state ? `${e.from_state} → ${e.to_state}` : (e.to_state || e.from_state)}
                        {e.member_count > 0 && ` · 成员 ${e.member_count}`}
                        {e.detail && <span style={{ color: 'var(--text-3)' }}>{` · ${e.detail}`}</span>}
                      </span>
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}
        </Spin>
      </Modal>

      {/* 僵尸组识别 Modal */}
      <Modal
        title="僵尸组识别（Empty 且长期无提交）"
        open={staleModalVisible}
        footer={null}
        onCancel={() => setStaleModalVisible(false)}
        width={760}
      >
        <div style={{ display: 'flex', gap: 10, alignItems: 'center', marginBottom: 12 }}>
          <span style={{ fontSize: 13 }}>闲置超过</span>
          <InputNumber min={1} max={365} value={staleDays} onChange={(v) => v && setStaleDays(v)} style={{ width: 80 }} />
          <span style={{ fontSize: 13 }}>天的 Empty 组</span>
          <Button icon={<SyncOutlined />} onClick={loadStale} loading={staleLoading}>查询</Button>
        </div>
        <Spin spinning={staleLoading}>
          {staleGroups.length === 0 ? (
            <div style={{ textAlign: 'center', color: 'var(--text-3)', padding: 32, fontSize: 13 }}>
              没有符合条件的僵尸组
            </div>
          ) : (
            <table className="bento-table">
              <thead>
                <tr>
                  <th>消费组</th>
                  <th style={{ width: 110 }}>闲置天数</th>
                  <th>最后提交</th>
                  <th>最后采集时间</th>
                  <th style={{ width: 80 }}>操作</th>
                </tr>
              </thead>
              <tbody>
                {staleGroups.map((g) => (
                  <tr key={`${g.cluster_id}-${g.group_id}`}>
                    <td>
                      <div style={{ fontWeight: 600 }}>{g.group_id}</div>
                      <div style={{ fontSize: 11, color: 'var(--text-3)' }}>{g.cluster_name}（#{g.cluster_id}）</div>
                    </td>
                    <td>{g.idle_days.toFixed(1)} 天</td>
                    <td>{formatTime(g.last_offset_update_at)}</td>
                    <td>{formatTime(g.last_seen_at)}</td>
                    <td>
                      <button className="bento-action-btn bento-action-btn--danger" onClick={() => deleteStaleGroup(g)}>
                        <DeleteOutlined /> 清理
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
        </Spin>
      </Modal>
    </div>
  )
}

export default ConsumerGroups
