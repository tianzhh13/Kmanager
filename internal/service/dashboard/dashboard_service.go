package dashboard

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"kafka-management-platform/internal/cache"
	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
	"kafka-management-platform/internal/service/monitor"
)

// OverviewResponse Dashboard 概览响应
type OverviewResponse struct {
	Clusters             ClusterStats          `json:"clusters"`
	TopicsTotal          int64                 `json:"topics_total"`
	BrokersOnline        *int                  `json:"brokers_online"`   // nil when VM unreachable
	PartitionsTotal      *int                  `json:"partitions_total"` // nil when VM unreachable
	UsersTotal           int64                 `json:"users_total"`
	ConsumerGroups       *ConsumerGroupStats   `json:"consumer_groups"` // nil when VM unreachable
	ConsumerGroupDetails []ConsumerGroupDetail `json:"consumer_group_details"`
	AuthTypeDist         map[string]int        `json:"auth_type_distribution"`
	ClusterSizes         []ClusterSizeItem     `json:"cluster_sizes"`
}

// ClusterStats 集群统计
type ClusterStats struct {
	Total   int `json:"total"`
	Healthy int `json:"healthy"`
	Warning int `json:"warning"`
	Error   int `json:"error"`
	Unknown int `json:"unknown"`
}

// ConsumerGroupStats 消费者组统计
type ConsumerGroupStats struct {
	Total    int   `json:"total"`
	TotalLag int64 `json:"total_lag"`
}

// ConsumerGroupDetail 消费者组详情（按集群分组）
type ConsumerGroupDetail struct {
	ClusterID   int64  `json:"cluster_id"`
	ClusterName string `json:"cluster_name"`
	GroupID     string `json:"group_id"`
	Topic       string `json:"topic"`
	TotalLag    int64  `json:"total_lag"`
	MemberCount int    `json:"member_count"`
}

// ClusterSizeItem 集群规模条目
type ClusterSizeItem struct {
	ClusterID    int64  `json:"cluster_id"`
	ClusterName  string `json:"cluster_name"`
	BrokerCount  *int   `json:"broker_count"` // nil when VM unreachable
	TopicCount   int64  `json:"topic_count"`
	HealthStatus string `json:"health_status"`
}

// Service Dashboard 业务逻辑
type Service struct {
	clusterRepo repository.ClusterRepository
	topicRepo   repository.TopicRepository
	userRepo    repository.UserRepository
	monitorSvc  *monitor.Service
	cache       *cache.MemoryCache
}

// NewService 创建 Dashboard 服务
func NewService(
	clusterRepo repository.ClusterRepository,
	topicRepo repository.TopicRepository,
	userRepo repository.UserRepository,
	monitorSvc *monitor.Service,
) *Service {
	return &Service{
		clusterRepo: clusterRepo,
		topicRepo:   topicRepo,
		userRepo:    userRepo,
		monitorSvc:  monitorSvc,
		cache:       cache.NewMemoryCache(30 * time.Second),
	}
}

const overviewCacheKey = "dashboard:overview"

// GetOverview 获取 Dashboard 概览数据（带 30s 缓存）
// 根据用户角色过滤：super_admin 看所有集群，其他角色只看已授权的集群
func (s *Service) GetOverview(ctx context.Context, userID int64, role string) (*OverviewResponse, error) {
	// 缓存 key 区分角色，避免权限泄露
	cacheKey := fmt.Sprintf("%s:role=%s:user=%d", overviewCacheKey, role, userID)

	// 检查缓存
	if cached, err := s.cache.Get(ctx, cacheKey); err == nil && cached != nil {
		if data, ok := cached.([]byte); ok {
			var resp OverviewResponse
			if err := json.Unmarshal(data, &resp); err == nil {
				return &resp, nil
			}
		}
	}

	resp := &OverviewResponse{
		AuthTypeDist: make(map[string]int),
	}

	// 1. MySQL 查询 — 使用 ListByUser 按角色过滤
	// 获取所有集群用于统计（无分页限制）
	clusters, _, err := s.clusterRepo.ListByUser(ctx, userID, models.UserRole(role), 0, 10000)
	if err != nil {
		return nil, fmt.Errorf("failed to list clusters: %w", err)
	}

	for _, c := range clusters {
		resp.AuthTypeDist[string(c.AuthType)]++
	}
	resp.Clusters.Total = len(clusters)

	// Topic 总数
	topicCount, err := s.topicRepo.Count(ctx)
	if err != nil {
		logger.Warn("Failed to count topics", "error", err)
	}
	resp.TopicsTotal = topicCount

	// 活跃用户总数
	userCount, err := s.userRepo.CountActive(ctx)
	if err != nil {
		logger.Warn("Failed to count active users", "error", err)
	}
	resp.UsersTotal = userCount

	// 2. VM 聚合数据
	clusterIDs := make([]int64, len(clusters))
	for i, c := range clusters {
		clusterIDs[i] = c.ClusterID
	}

	vmData := s.monitorSvc.GetDashboardVMData(ctx, clusterIDs)
	if vmData != nil {
		if vmData.TotalBrokers > 0 {
			resp.BrokersOnline = &vmData.TotalBrokers
		}
		if vmData.TotalPartitions > 0 {
			resp.PartitionsTotal = &vmData.TotalPartitions
		}
		if vmData.CGTotal > 0 || vmData.CGLag > 0 {
			resp.ConsumerGroups = &ConsumerGroupStats{
				Total:    vmData.CGTotal,
				TotalLag: vmData.CGLag,
			}
		}
		// 转换 CGDetails（需要从 clusters 映射 cluster_name）
		if len(vmData.CGDetails) > 0 {
			clusterNameMap := make(map[int64]string, len(clusters))
			for _, c := range clusters {
				clusterNameMap[c.ClusterID] = c.ClusterName
			}
			details := make([]ConsumerGroupDetail, len(vmData.CGDetails))
			for i, d := range vmData.CGDetails {
				details[i] = ConsumerGroupDetail{
					ClusterID:   d.ClusterID,
					ClusterName: clusterNameMap[d.ClusterID],
					GroupID:     d.GroupID,
					Topic:       d.Topic,
					TotalLag:    d.TotalLag,
					MemberCount: d.MemberCount,
				}
			}
			resp.ConsumerGroupDetails = details
		}
	}

	// Dashboard 只读 VM 已采集的快照，不在页面请求中同步直连 Kafka。
	// Kafka 兜底在下线集群上会叠加等待；采集缺失时展示 unknown，待 Collector 刷新。
	// 3. Per-cluster topic count
	topicCountByCluster, err := s.topicRepo.CountByCluster(ctx)
	if err != nil {
		logger.Warn("Failed to count topics by cluster", "error", err)
		topicCountByCluster = make(map[int64]int64)
	}

	// 4. 构建 cluster_sizes + 统计健康状态。
	// 健康态使用 Collector 持久化的快照，页面请求不再根据 VM 历史数据推断。
	healthStatusByCluster := make(map[int64]string, len(clusterIDs))
	for _, cluster := range clusters {
		status := string(cluster.HealthStatus)
		if status == "" {
			status = string(models.ClusterHealthUnknown)
		}
		healthStatusByCluster[cluster.ClusterID] = status
	}

	healthy, warning, errorN, unknown := 0, 0, 0, 0
	resp.ClusterSizes = make([]ClusterSizeItem, 0, len(clusters))

	for _, c := range clusters {
		item := ClusterSizeItem{
			ClusterID:   c.ClusterID,
			ClusterName: c.ClusterName,
			TopicCount:  topicCountByCluster[c.ClusterID],
		}

		if vmData != nil {
			if bc, ok := vmData.BrokerCountByCluster[c.ClusterID]; ok {
				item.BrokerCount = &bc
			}
		}
		item.HealthStatus = healthStatusByCluster[c.ClusterID]
		if item.HealthStatus == "" {
			item.HealthStatus = "unknown"
		}

		switch item.HealthStatus {
		case string(models.ClusterHealthHealthy):
			healthy++
		case string(models.ClusterHealthDegraded):
			warning++
		case string(models.ClusterHealthUnhealthy):
			errorN++
		default:
			unknown++
		}

		resp.ClusterSizes = append(resp.ClusterSizes, item)
	}

	resp.Clusters.Healthy = healthy
	resp.Clusters.Warning = warning
	resp.Clusters.Error = errorN
	resp.Clusters.Unknown = unknown

	// 写入缓存（使用角色区分的 key）
	if data, err := json.Marshal(resp); err == nil {
		_ = s.cache.Set(ctx, cacheKey, data, 0)
	}

	return resp, nil
}
