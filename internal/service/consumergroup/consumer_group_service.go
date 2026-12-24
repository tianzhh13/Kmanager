package consumergroup

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
	"kafka-management-platform/internal/service/audit"
	"kafka-management-platform/internal/service/monitor"
	"kafka-management-platform/pkg/encryption"
	"kafka-management-platform/pkg/kafka"

	"github.com/IBM/sarama"
)

// LagProvider 消费组 Lag 数据源（由 monitor 服务提供，批量计算）
type LagProvider interface {
	GetConsumerGroupLags(ctx context.Context, clusterID int64) ([]*monitor.ConsumerGroupInfo, error)
}

// Service 消费组管理服务
// 实时数据（成员/分配/offset）直连 Kafka 查询；时间线数据（提交时间/最后采集时间/重平衡历史）来自采集器维护的活动表
type Service struct {
	clusterRepo     repository.ClusterRepository
	activityRepo    repository.ConsumerGroupRepository
	lagSvc          LagProvider
	encryptionSvc   *encryption.Service
	kerberosBaseDir string
}

// NewService 创建消费组管理服务
func NewService(
	clusterRepo repository.ClusterRepository,
	activityRepo repository.ConsumerGroupRepository,
	lagSvc LagProvider,
	encryptionSvc *encryption.Service,
	kerberosBaseDir string,
) *Service {
	return &Service{
		clusterRepo:     clusterRepo,
		activityRepo:    activityRepo,
		lagSvc:          lagSvc,
		encryptionSvc:   encryptionSvc,
		kerberosBaseDir: kerberosBaseDir,
	}
}

// getAdminClient 获取 AdminClient（与 monitor 服务同样的解密流程）
func (s *Service) getAdminClient(ctx context.Context, clusterID int64) (*kafka.AdminClient, error) {
	cluster, err := s.clusterRepo.FindByID(ctx, clusterID)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster: %w", err)
	}

	var authConfigJSON string
	if cluster.AuthConfig != "" {
		decrypted, err := s.encryptionSvc.DecryptString(cluster.AuthConfig)
		if err != nil {
			return nil, fmt.Errorf("failed to decrypt auth config: %w", err)
		}
		authConfigJSON = decrypted
	}

	return kafka.NewAdminClientWithKerberos(cluster, authConfigJSON, s.kerberosBaseDir)
}

// GroupMemberInfo 组成员详情（KIP-345 静态成员标记 + 分区分配）
type GroupMemberInfo struct {
	MemberID        string           `json:"member_id"`         // 协调者分配的成员 ID
	ClientID        string           `json:"client_id"`         // 客户端 ID
	ClientHost      string           `json:"client_host"`       // 客户端主机
	GroupInstanceID string           `json:"group_instance_id"` // KIP-345 静态成员 ID（空表示动态成员）
	IsStatic        bool             `json:"is_static"`         // 是否静态成员
	Assignment      []TopicPartition `json:"assignment"`        // 分配到的分区
}

// TopicPartition topic 分区对
type TopicPartition struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
}

// ConsumerGroupDetail 消费组详情（实时 + 时间线）
type ConsumerGroupDetail struct {
	GroupID      string            `json:"group_id"`
	State        string            `json:"state"`
	ProtocolType string            `json:"protocol_type"`
	Protocol     string            `json:"protocol"`
	Members      []GroupMemberInfo `json:"members"`

	// 时间线（来自采集器活动表；无记录时为零值）
	LastOffsetUpdateAt *time.Time `json:"last_offset_update_at"` // 最后提交偏移时间
	LastSeenAt         *time.Time `json:"last_seen_at"`          // 最后采集时间
	FirstSeenAt        *time.Time `json:"first_seen_at"`         // 首次观测时间
	LastRebalanceAt    *time.Time `json:"last_rebalance_at"`     // 最后重平衡时间
	RebalanceCount     int64      `json:"rebalance_count"`       // 累计重平衡次数
	LastStateChangeAt  *time.Time `json:"last_state_change_at"`  // 最后状态变更时间
}

// ConsumerGroupSummary 消费组列表项（实时状态 + 活动时间线）
type ConsumerGroupSummary struct {
	GroupID            string     `json:"group_id"`
	State              string     `json:"state"`
	ProtocolType       string     `json:"protocol_type"`
	MemberCount        int        `json:"member_count"`
	StaticMemberCount  int        `json:"static_member_count"` // KIP-345 静态成员数
	TotalLag           int64      `json:"total_lag"`
	Topics             []string   `json:"topics"` // 订阅的 topic 列表
	LastOffsetUpdateAt *time.Time `json:"last_offset_update_at"`
	LastSeenAt         *time.Time `json:"last_seen_at"`
	FirstSeenAt        *time.Time `json:"first_seen_at"`
	LastRebalanceAt    *time.Time `json:"last_rebalance_at"`
	RebalanceCount     int64      `json:"rebalance_count"`
	// 近期（默认 1 小时）重平衡次数，用于识别重平衡风暴
	RecentRebalanceCount int64 `json:"recent_rebalance_count"`
}

// GroupTimelineEvent 组状态机时间线事件（来自采集器事件表）
type GroupTimelineEvent struct {
	EventType   string    `json:"event_type"`
	FromState   string    `json:"from_state"`
	ToState     string    `json:"to_state"`
	MemberCount int       `json:"member_count"`
	Detail      string    `json:"detail"`
	CreatedAt   time.Time `json:"created_at"`
}

// GroupTimelineResponse 状态机时间线响应
type GroupTimelineResponse struct {
	GroupID string               `json:"group_id"`
	State   string               `json:"state"`
	Events  []GroupTimelineEvent `json:"events"`
}

// StaleGroupsResponse 僵尸组分析响应
type StaleGroupsResponse struct {
	Groups        []StaleGroupInfo `json:"groups"`
	ThresholdDays int              `json:"threshold_days"`
}

// StaleGroupInfo 僵尸组信息（Empty 且长期无提交）
type StaleGroupInfo struct {
	GroupID            string     `json:"group_id"`
	ClusterID          int64      `json:"cluster_id"`
	ClusterName        string     `json:"cluster_name"`
	State              string     `json:"state"`
	MemberCount        int        `json:"member_count"`
	FirstSeenAt        *time.Time `json:"first_seen_at"`
	LastSeenAt         *time.Time `json:"last_seen_at"`
	LastOffsetUpdateAt *time.Time `json:"last_offset_update_at"`
	IdleDays           float64    `json:"idle_days"` // 距最后提交活跃天数
}

// isStaticMember 判断是否 KIP-345 静态成员
func isStaticMember(gmd *sarama.GroupMemberDescription) bool {
	return gmd != nil && gmd.GroupInstanceId != nil && *gmd.GroupInstanceId != ""
}

// memberSignature 构建成员签名（成员集合 hash，用于成员变更检测）
func memberSignature(members map[string]*sarama.GroupMemberDescription) string {
	ids := make([]string, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return strings.Join(ids, ",")
}

// buildMemberInfos 构建成员详情（含分区分配解析）
func buildMemberInfos(members map[string]*sarama.GroupMemberDescription) []GroupMemberInfo {
	infos := make([]GroupMemberInfo, 0, len(members))
	for memberID, m := range members {
		info := GroupMemberInfo{
			MemberID:   memberID,
			ClientID:   m.ClientId,
			ClientHost: m.ClientHost,
			IsStatic:   isStaticMember(m),
		}
		if m.GroupInstanceId != nil {
			info.GroupInstanceID = *m.GroupInstanceId
		}

		// 解析 MemberAssignment（分配到的分区）
		if assignment, err := m.GetMemberAssignment(); err == nil && assignment != nil {
			for topic, partitions := range assignment.Topics {
				sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
				for _, p := range partitions {
					info.Assignment = append(info.Assignment, TopicPartition{Topic: topic, Partition: p})
				}
			}
		}
		infos = append(infos, info)
	}
	// 按成员 ID 排序，保证展示稳定
	sort.Slice(infos, func(i, j int) bool { return infos[i].MemberID < infos[j].MemberID })
	return infos
}

// ListConsumerGroups 获取集群所有消费组（实时状态 + 活动时间线 + TotalLag）
func (s *Service) ListConsumerGroups(ctx context.Context, clusterID int64, includeInternal bool) ([]ConsumerGroupSummary, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	defer adminClient.Close()

	groups, err := adminClient.ListConsumerGroups()
	if err != nil {
		return nil, fmt.Errorf("failed to list consumer groups: %w", err)
	}

	groupIDs := make([]string, 0, len(groups))
	for id := range groups {
		if !includeInternal && strings.HasPrefix(id, "__") {
			continue
		}
		groupIDs = append(groupIDs, id)
	}
	sort.Strings(groupIDs)

	if len(groupIDs) == 0 {
		return []ConsumerGroupSummary{}, nil
	}

	// 批量描述消费组（一次请求）
	descs, err := adminClient.DescribeConsumerGroups(groupIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to describe consumer groups: %w", err)
	}

	// 活动表（时间线）
	activities, err := s.activityRepo.ListByCluster(ctx, clusterID)
	if err != nil {
		logger.Warn("Failed to load consumer group activities", "cluster_id", clusterID, "error", err)
		activities = nil
	}
	activityMap := make(map[string]*models.ConsumerGroupActivity, len(activities))
	for _, a := range activities {
		activityMap[a.GroupID] = a
	}

	// 近期重平衡次数（1 小时窗口，SQL 聚合）
	recentCounts, err := s.activityRepo.CountRebalanceEventsSince(ctx, clusterID, time.Now().Add(-time.Hour))
	if err != nil {
		logger.Warn("Failed to count recent rebalance events", "cluster_id", clusterID, "error", err)
		recentCounts = map[string]int64{}
	}

	// TotalLag（批量取一次，避免逐组查询）
	lagByGroup := make(map[string]int64)
	if s.lagSvc != nil {
		if lags, err := s.lagSvc.GetConsumerGroupLags(ctx, clusterID); err == nil {
			for _, l := range lags {
				lagByGroup[l.GroupID] = l.TotalLag
			}
		} else {
			logger.Warn("Failed to load consumer group lags", "cluster_id", clusterID, "error", err)
		}
	}

	result := make([]ConsumerGroupSummary, 0, len(descs))
	for _, desc := range descs {
		if desc.ErrorCode != 0 {
			logger.Warn("Error describing consumer group", "group", desc.GroupId, "error_code", desc.ErrorCode)
			continue
		}

		summary := ConsumerGroupSummary{
			GroupID:      desc.GroupId,
			State:        desc.State,
			ProtocolType: desc.ProtocolType,
		}

		// 成员信息
		topicSet := make(map[string]struct{})
		for _, m := range desc.Members {
			if isStaticMember(m) {
				summary.StaticMemberCount++
			}
			if assignment, err := m.GetMemberAssignment(); err == nil && assignment != nil {
				for topic := range assignment.Topics {
					topicSet[topic] = struct{}{}
				}
			}
		}
		summary.MemberCount = len(desc.Members)
		for topic := range topicSet {
			summary.Topics = append(summary.Topics, topic)
		}
		sort.Strings(summary.Topics)

		// TotalLag（来自批量 lag 查询结果）
		summary.TotalLag = lagByGroup[desc.GroupId]

		// 活动时间线
		if a, ok := activityMap[desc.GroupId]; ok {
			summary.LastOffsetUpdateAt = a.LastOffsetUpdateAt
			summary.LastSeenAt = &a.LastSeenAt
			summary.FirstSeenAt = &a.FirstSeenAt
			summary.LastRebalanceAt = a.LastRebalanceAt
			summary.RebalanceCount = a.RebalanceCount
		}
		summary.RecentRebalanceCount = recentCounts[desc.GroupId]

		result = append(result, summary)
	}
	return result, nil
}

// GetConsumerGroupDetail 获取单个消费组详情（成员/分配 + 时间线）
func (s *Service) GetConsumerGroupDetail(ctx context.Context, clusterID int64, groupID string) (*ConsumerGroupDetail, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	defer adminClient.Close()

	descs, err := adminClient.DescribeConsumerGroups([]string{groupID})
	if err != nil {
		return nil, fmt.Errorf("failed to describe consumer group: %w", err)
	}
	if len(descs) == 0 {
		return nil, fmt.Errorf("consumer group not found: %s", groupID)
	}
	desc := descs[0]
	if desc.ErrorCode != 0 {
		return nil, fmt.Errorf("error describing consumer group: code %d", desc.ErrorCode)
	}

	detail := &ConsumerGroupDetail{
		GroupID:      desc.GroupId,
		State:        desc.State,
		ProtocolType: desc.ProtocolType,
		Protocol:     desc.Protocol,
		Members:      buildMemberInfos(desc.Members),
	}

	// 活动时间线
	if a, err := s.activityRepo.FindByGroup(ctx, clusterID, groupID); err == nil && a != nil {
		detail.LastOffsetUpdateAt = a.LastOffsetUpdateAt
		detail.LastSeenAt = &a.LastSeenAt
		detail.FirstSeenAt = &a.FirstSeenAt
		detail.LastRebalanceAt = a.LastRebalanceAt
		detail.RebalanceCount = a.RebalanceCount
		detail.LastStateChangeAt = a.LastStateChangeAt
	}

	return detail, nil
}

// GetGroupTimeline 获取组状态机时间线（近 N 天事件）
func (s *Service) GetGroupTimeline(ctx context.Context, clusterID int64, groupID string, days int) (*GroupTimelineResponse, error) {
	if days <= 0 || days > 30 {
		days = 7
	}
	since := time.Now().AddDate(0, 0, -days)

	events, err := s.activityRepo.ListEvents(ctx, clusterID, groupID, since, 500)
	if err != nil {
		return nil, fmt.Errorf("failed to load group timeline: %w", err)
	}

	resp := &GroupTimelineResponse{
		GroupID: groupID,
		Events:  make([]GroupTimelineEvent, 0, len(events)),
	}

	// 当前状态（实时查一次）
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	defer adminClient.Close()
	if descs, err := adminClient.DescribeConsumerGroups([]string{groupID}); err == nil && len(descs) > 0 && descs[0].ErrorCode == 0 {
		resp.State = descs[0].State
	}

	for _, e := range events {
		resp.Events = append(resp.Events, GroupTimelineEvent{
			EventType:   e.EventType,
			FromState:   e.FromState,
			ToState:     e.ToState,
			MemberCount: e.MemberCount,
			Detail:      e.Detail,
			CreatedAt:   e.CreatedAt,
		})
	}
	return resp, nil
}

// ListStaleGroups 列出僵尸组候选：Empty 状态且超过 thresholdDays 无提交活动的组
func (s *Service) ListStaleGroups(ctx context.Context, clusterID int64, thresholdDays int) (*StaleGroupsResponse, error) {
	if thresholdDays <= 0 {
		thresholdDays = 7
	}

	// 僵尸组要求：状态为 Empty（无成员）且超过阈值无提交活动
	// 注意：last_seen_at 是采集器最后看到该组的时间（Empty 组每轮都会被刷新），
	// 只有 last_offset_update_at 才代表消费活跃度。
	notActiveSince := time.Now().AddDate(0, 0, -thresholdDays)
	activities, err := s.activityRepo.ListStale(ctx, notActiveSince, []string{models.GroupStateEmpty})
	if err != nil {
		return nil, fmt.Errorf("failed to list stale groups: %w", err)
	}

	// 集群名映射
	clusters, _, err := s.clusterRepo.List(ctx, 0, 1000)
	if err != nil {
		return nil, fmt.Errorf("failed to list clusters: %w", err)
	}
	clusterNames := make(map[int64]string, len(clusters))
	for _, c := range clusters {
		clusterNames[c.ClusterID] = c.ClusterName
	}

	now := time.Now()
	result := &StaleGroupsResponse{ThresholdDays: thresholdDays}
	for _, a := range activities {
		if clusterID > 0 && a.ClusterID != clusterID {
			continue
		}
		info := StaleGroupInfo{
			GroupID:            a.GroupID,
			ClusterID:          a.ClusterID,
			ClusterName:        clusterNames[a.ClusterID],
			State:              a.State,
			MemberCount:        a.MemberCount,
			FirstSeenAt:        &a.FirstSeenAt,
			LastSeenAt:         &a.LastSeenAt,
			LastOffsetUpdateAt: a.LastOffsetUpdateAt,
		}
		// 闲置天数按最后提交活跃计算（从未提交过的组以首次观测时间为基准）
		lastActive := a.FirstSeenAt
		if a.LastOffsetUpdateAt != nil {
			lastActive = *a.LastOffsetUpdateAt
		}
		info.IdleDays = now.Sub(lastActive).Hours() / 24
		result.Groups = append(result.Groups, info)
	}
	return result, nil
}

// DeleteConsumerGroup 清理消费组（先删已提交 offset，再删组；仅 Empty 组可删）
func (s *Service) DeleteConsumerGroup(ctx context.Context, clusterID int64, groupID string, skipEmptyCheck bool) error {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return err
	}
	defer adminClient.Close()

	// 审计前值（2026-12-21）
	before := map[string]interface{}{"group_id": groupID, "cluster_id": clusterID}

	// 安全校验：仅 Empty 状态组可删除
	if !skipEmptyCheck {
		descs, err := adminClient.DescribeConsumerGroups([]string{groupID})
		if err != nil {
			return fmt.Errorf("failed to describe consumer group: %w", err)
		}
		if len(descs) == 0 {
			return fmt.Errorf("consumer group not found: %s", groupID)
		}
		desc := descs[0]
		if desc.ErrorCode != 0 {
			return fmt.Errorf("error describing consumer group: code %d", desc.ErrorCode)
		}
		if desc.State != models.GroupStateEmpty && desc.State != models.GroupStateDead {
			return fmt.Errorf("consumer group is %s (not Empty): only empty groups can be deleted to avoid interrupting active consumers", desc.State)
		}
		before["state"] = string(desc.State)
	}
	audit.SetBefore(ctx, before)

	// 1. 删除已提交 offset（僵尸组核心清理动作）
	if err := adminClient.DeleteConsumerGroupOffsets(groupID); err != nil {
		return fmt.Errorf("failed to delete group offsets: %w", err)
	}

	// 2. 删除组（无 offset 的 Dead/Empty 组会被 coordinator 清理）
	if err := adminClient.DeleteConsumerGroup(groupID); err != nil {
		// 无 offset 的组可能已自动清理，忽略"组不存在"类错误
		logger.Warn("Delete group after offsets cleanup failed", "group", groupID, "error", err)
	}

	// 3. 记录删除事件（审计依据）
	_ = s.activityRepo.CreateEvent(ctx, &models.ConsumerGroupEvent{
		ClusterID: clusterID,
		GroupID:   groupID,
		EventType: models.GroupEventGroupDeleted,
		FromState: models.GroupStateEmpty,
		ToState:   models.GroupStateDead,
		Detail:    "deleted via management platform",
	})
	audit.SetAfter(ctx, map[string]interface{}{"deleted": true, "group_id": groupID})

	return nil
}
