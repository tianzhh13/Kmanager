import api from './api'

// 消费组成员详情（与后端 consumergroup.GroupMemberInfo 对应）
export interface GroupMember {
  member_id: string
  client_id: string
  client_host: string
  group_instance_id: string // KIP-345 静态成员 ID（空表示动态成员）
  is_static: boolean
  assignment: { topic: string; partition: number }[]
}

// 消费组详情（实时 + 时间线）
export interface ConsumerGroupDetail {
  group_id: string
  state: string
  protocol_type: string
  protocol: string
  members: GroupMember[]
  // 时间线（来自采集器活动表）
  last_offset_update_at: string | null
  last_seen_at: string | null
  first_seen_at: string | null
  last_rebalance_at: string | null
  rebalance_count: number
  last_state_change_at: string | null
}

// 消费组列表项
export interface ConsumerGroupSummary {
  group_id: string
  state: string
  protocol_type: string
  member_count: number
  static_member_count: number
  total_lag: number
  topics: string[]
  last_offset_update_at: string | null
  last_seen_at: string | null
  first_seen_at: string | null
  last_rebalance_at: string | null
  rebalance_count: number
  recent_rebalance_count: number // 近 1 小时重平衡次数
}

// 状态机时间线事件
export interface GroupTimelineEvent {
  event_type: 'state_change' | 'rebalance' | 'member_change' | 'group_created' | 'group_deleted' | string
  from_state: string
  to_state: string
  member_count: number
  detail: string
  created_at: string
}

export interface GroupTimeline {
  group_id: string
  state: string
  events: GroupTimelineEvent[]
}

// 僵尸组
export interface StaleGroupInfo {
  group_id: string
  cluster_id: number
  cluster_name: string
  state: string
  member_count: number
  first_seen_at: string | null
  last_seen_at: string | null
  last_offset_update_at: string | null
  idle_days: number
}

export const consumerGroupService = {
  // 消费组列表（实时状态 + 活动时间线）
  list: async (clusterId: number, includeInternal = false): Promise<ConsumerGroupSummary[]> => {
    const response = await api.get('/consumer-groups', {
      params: { cluster_id: clusterId, include_internal: includeInternal },
    })
    return response.data.data || []
  },

  // 消费组详情（成员/分配/时间线）
  get: async (groupId: string, clusterId: number): Promise<ConsumerGroupDetail> => {
    const response = await api.get(`/consumer-groups/${encodeURIComponent(groupId)}`, {
      params: { cluster_id: clusterId },
    })
    return response.data
  },

  // 状态机时间线（事件列表）
  timeline: async (groupId: string, clusterId: number, days = 7): Promise<GroupTimeline> => {
    const response = await api.get(`/consumer-groups/${encodeURIComponent(groupId)}/timeline`, {
      params: { cluster_id: clusterId, days },
    })
    return response.data
  },

  // 僵尸组列表（clusterId 为 0 表示全部集群）
  stale: async (clusterId: number | null, days = 7): Promise<StaleGroupInfo[]> => {
    const params: Record<string, number> = { days }
    if (clusterId && clusterId > 0) params.cluster_id = clusterId
    const response = await api.get('/consumer-groups/stale', { params })
    return response.data.groups || []
  },

  // 清理消费组（仅 Empty 组）
  remove: async (groupId: string, clusterId: number): Promise<void> => {
    await api.delete(`/consumer-groups/${encodeURIComponent(groupId)}`, {
      data: { cluster_id: clusterId },
    })
  },
}
