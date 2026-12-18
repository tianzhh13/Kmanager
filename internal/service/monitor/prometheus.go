package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"kafka-management-platform/internal/cache"
	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/middleware"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
	"kafka-management-platform/pkg/encryption"
	"kafka-management-platform/pkg/kafka"
	"kafka-management-platform/pkg/victoriametrics"

	"github.com/gin-gonic/gin"
)

var (
	// ErrNoJMXExporterURL 集群未配置 JMX Exporter URL
	ErrNoJMXExporterURL = fmt.Errorf("cluster does not have JMX Exporter URL configured")
)

// TopicPartitionInfo Topic 分区信息（别名）
type TopicPartitionInfo = kafka.TopicPartitionInfo

// ClusterMetricsResponse 集群指标响应
type ClusterMetricsResponse struct {
	ClusterID int64 `json:"cluster_id"`

	// 来自 JMX Exporter
	BrokerMetrics *BrokerMetrics `json:"broker_metrics"`

	// 来自内置 Kafka Exporter
	ConsumerGroups []*ConsumerGroupInfo `json:"consumer_groups"`

	// 元数据
	Brokers     []BrokerInfo `json:"brokers"`
	BrokerCount int          `json:"broker_count"`
	TopicCount  int          `json:"topic_count"`

	// 监控状态
	JMXExporterAvailable   bool `json:"jmx_exporter_available"`
	KafkaExporterAvailable bool `json:"kafka_exporter_available"`
}

// Service 监控服务（整合 JMX Exporter + 内置 Kafka Exporter）
type Service struct {
	clusterRepo   repository.ClusterRepository
	encryptionSvc *encryption.Service
	jmxClients    sync.Map              // clusterID -> *JMXClient（并发安全）
	kafkaExporter *KafkaExporterService // 内置 Kafka Exporter
	vmClient      *victoriametrics.Client
}

// NewService 创建监控服务
func NewService(
	clusterRepo repository.ClusterRepository,
	encryptionSvc *encryption.Service,
	vmClient *victoriametrics.Client,
	kerberosBaseDir string,
) *Service {
	return &Service{
		clusterRepo:   clusterRepo,
		encryptionSvc: encryptionSvc,
		jmxClients:    sync.Map{},
		kafkaExporter: NewKafkaExporterService(clusterRepo, encryptionSvc, kerberosBaseDir),
		vmClient:      vmClient,
	}
}

// getJMXClient 获取或创建 JMX 客户端
func (s *Service) getJMXClient(clusterID int64, jmxURL string) *JMXClient {
	if val, ok := s.jmxClients.Load(clusterID); ok {
		return val.(*JMXClient)
	}

	client := NewJMXClient(jmxURL)
	actual, _ := s.jmxClients.LoadOrStore(clusterID, client)
	return actual.(*JMXClient)
}

// GetClusterMetrics 获取集群监控指标（整合 JMX + Kafka Exporter）
func (s *Service) GetClusterMetrics(ctx context.Context, clusterID int64) (*ClusterMetricsResponse, error) {
	return s.getClusterMetrics(ctx, clusterID, true)
}

// GetClusterKafkaMetrics 获取 Kafka Admin 指标，不等待 JMX Exporter。
// Collector 使用该方法让 Kafka 与 JMX 采集拥有独立超时。
func (s *Service) GetClusterKafkaMetrics(ctx context.Context, clusterID int64) (*ClusterMetricsResponse, error) {
	return s.getClusterMetrics(ctx, clusterID, false)
}

func (s *Service) getClusterMetrics(ctx context.Context, clusterID int64, includeJMX bool) (*ClusterMetricsResponse, error) {
	logger.Debug("Getting cluster metrics", "cluster_id", clusterID)

	cluster, err := s.clusterRepo.FindByID(ctx, clusterID)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster: %w", err)
	}

	response := &ClusterMetricsResponse{
		ClusterID: clusterID,
	}

	// 这些数据源并行查询。不要在共享服务里设置过短的总超时，
	// Collector 也会调用此方法；UI 请求的截止时间由 HTTP handler 管理。
	var wg sync.WaitGroup

	// 1. 从 JMX Exporter 并行获取 Broker 指标（支持多个 Broker）
	s.startJMXFetch(ctx, &wg, response, cluster, clusterID, includeJMX)

	// 2+3. Kafka Admin 数据源：独立建连（每路一个短生命周期 client，用完即关）
	wg.Add(1)
	go func() {
		defer wg.Done()
		consumerGroups, err := s.kafkaExporter.GetAllConsumerGroupLags(ctx, clusterID)
		if err != nil {
			logger.Warn("Failed to get consumer group lags", "cluster_id", clusterID, "error", err)
			response.KafkaExporterAvailable = false
		} else {
			response.ConsumerGroups = consumerGroups
			response.KafkaExporterAvailable = true
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		metadata, err := s.kafkaExporter.GetClusterMetadata(ctx, clusterID)
		if err != nil {
			logger.Warn("Failed to get cluster metadata", "cluster_id", clusterID, "error", err)
		} else {
			response.Brokers = metadata.Brokers
			response.BrokerCount = len(metadata.Brokers)
			response.TopicCount = metadata.TopicCount
		}
	}()

	wg.Wait()

	return response, nil
}

// getClusterMetricsWithAdmin 基于池化共享 AdminClient 的集群指标（Task 11.1 / design D8）。
// Kafka 两路复用传入 client，不创建也不关闭；仅 collector 使用（includeJMX=false 路径）。
func (s *Service) getClusterMetricsWithAdmin(ctx context.Context, clusterID int64, includeJMX bool, adminClient *kafka.AdminClient) (*ClusterMetricsResponse, error) {
	logger.Debug("Getting cluster metrics (pooled admin)", "cluster_id", clusterID)

	cluster, err := s.clusterRepo.FindByID(ctx, clusterID)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster: %w", err)
	}

	response := &ClusterMetricsResponse{
		ClusterID: clusterID,
	}

	var wg sync.WaitGroup
	s.startJMXFetch(ctx, &wg, response, cluster, clusterID, includeJMX)

	wg.Add(1)
	go func() {
		defer wg.Done()
		consumerGroups, err := s.kafkaExporter.GetAllConsumerGroupLagsWithAdmin(ctx, adminClient, clusterID)
		if err != nil {
			logger.Warn("Failed to get consumer group lags", "cluster_id", clusterID, "error", err)
			response.KafkaExporterAvailable = false
		} else {
			response.ConsumerGroups = consumerGroups
			response.KafkaExporterAvailable = true
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		metadata, err := s.kafkaExporter.GetClusterMetadataWithAdmin(ctx, adminClient)
		if err != nil {
			logger.Warn("Failed to get cluster metadata", "cluster_id", clusterID, "error", err)
		} else {
			response.Brokers = metadata.Brokers
			response.BrokerCount = len(metadata.Brokers)
			response.TopicCount = metadata.TopicCount
		}
	}()

	wg.Wait()
	return response, nil
}

// startJMXFetch 按配置并行拉取 JMX Exporter 聚合指标（结果写入 response）
func (s *Service) startJMXFetch(ctx context.Context, wg *sync.WaitGroup, response *ClusterMetricsResponse, cluster *models.Cluster, clusterID int64, includeJMX bool) {
	if !includeJMX || cluster.JMXExporterURLs == "" {
		return
	}
	urls := ParseJMXExporterURLs(cluster.JMXExporterURLs)
	if len(urls) == 0 {
		return
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		multiClient := NewMultiJMXClient(urls)
		brokerMetrics, err := multiClient.GetAggregatedMetrics(ctx)
		if err != nil {
			logger.Warn("Failed to get JMX metrics", "cluster_id", clusterID, "error", err)
			response.JMXExporterAvailable = false
		} else {
			response.BrokerMetrics = brokerMetrics
			response.JMXExporterAvailable = true
		}
	}()
}

// GetConsumerGroupLags 获取消费者组 Lag（内置 Kafka Exporter）
func (s *Service) GetConsumerGroupLags(ctx context.Context, clusterID int64) ([]*ConsumerGroupInfo, error) {
	return s.kafkaExporter.GetAllConsumerGroupLags(ctx, clusterID)
}

// GetConsumerGroupInfo 获取单个消费者组详情
func (s *Service) GetConsumerGroupInfo(ctx context.Context, clusterID int64, groupID string) (*ConsumerGroupInfo, error) {
	return s.kafkaExporter.GetConsumerGroupInfo(ctx, clusterID, groupID)
}

// GetConsumerGroupDescriptions 获取消费组的完整描述（状态/成员/协议），
// 供 collector 做状态机与成员变更检测使用
func (s *Service) GetConsumerGroupDescriptions(ctx context.Context, clusterID int64, groupIDs []string) (map[string]*ConsumerGroupDescription, error) {
	return s.kafkaExporter.GetConsumerGroupDescriptions(ctx, clusterID, groupIDs)
}

// GetTopicPartitionCount 获取 Topic 分区数
func (s *Service) GetTopicPartitionCount(ctx context.Context, clusterID int64) (map[string]int32, error) {
	return s.kafkaExporter.GetTopicPartitionCount(ctx, clusterID)
}

// GetTopicPartitionDetails 获取 Topic 分区详情
func (s *Service) GetTopicPartitionDetails(ctx context.Context, clusterID int64) ([]TopicPartitionInfo, error) {
	return s.kafkaExporter.GetTopicPartitionDetails(ctx, clusterID)
}

// GetTopicPartitionOffsets 获取 Topic 分区的 LogEndOffset
func (s *Service) GetTopicPartitionOffsets(ctx context.Context, clusterID int64, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return s.kafkaExporter.GetTopicPartitionOffsets(ctx, clusterID, topicPartitions)
}

// GetTopicPartitionStartOffsets 获取 Topic 分区的 LogStartOffset（最旧偏移量）
func (s *Service) GetTopicPartitionStartOffsets(ctx context.Context, clusterID int64, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return s.kafkaExporter.GetTopicPartitionStartOffsets(ctx, clusterID, topicPartitions)
}

// GetClusterMetadata 获取集群元数据（Broker 列表、Controller、Topic 数量）
func (s *Service) GetClusterMetadata(ctx context.Context, clusterID int64) (*ClusterMetadataInfo, error) {
	return s.kafkaExporter.GetClusterMetadata(ctx, clusterID)
}

// ── collector 池化 AdminClient 入口（Task 11.1 / design D8）──────────────────
// WithAdmin 变体不创建也不关闭 client：client 生命周期归 collector 的 adminPool 所有，
// 单轮采集共享一个连接，消除每调用一次建一个 AdminClient 的连接风暴。

// CreateAdminClientForCluster 为指定集群创建独立 AdminClient（调用方负责 Close）
func (s *Service) CreateAdminClientForCluster(ctx context.Context, clusterID int64) (*kafka.AdminClient, error) {
	return s.kafkaExporter.CreateAdminClientForCluster(ctx, clusterID)
}

// GetClusterKafkaMetricsWithAdmin 基于池化 AdminClient 获取 Kafka Admin 指标（不等待 JMX）
func (s *Service) GetClusterKafkaMetricsWithAdmin(ctx context.Context, clusterID int64, adminClient *kafka.AdminClient) (*ClusterMetricsResponse, error) {
	return s.getClusterMetricsWithAdmin(ctx, clusterID, false, adminClient)
}

// GetAllConsumerGroupLagsWithAdmin 基于池化 AdminClient 获取所有消费者组 Lag
func (s *Service) GetAllConsumerGroupLagsWithAdmin(ctx context.Context, clusterID int64, adminClient *kafka.AdminClient) ([]*ConsumerGroupInfo, error) {
	return s.kafkaExporter.GetAllConsumerGroupLagsWithAdmin(ctx, adminClient, clusterID)
}

// GetClusterMetadataWithAdmin 基于池化 AdminClient 获取集群元数据
func (s *Service) GetClusterMetadataWithAdmin(ctx context.Context, adminClient *kafka.AdminClient) (*ClusterMetadataInfo, error) {
	return s.kafkaExporter.GetClusterMetadataWithAdmin(ctx, adminClient)
}

// GetTopicPartitionCountWithAdmin 基于池化 AdminClient 获取 Topic 分区数
func (s *Service) GetTopicPartitionCountWithAdmin(ctx context.Context, adminClient *kafka.AdminClient) (map[string]int32, error) {
	return s.kafkaExporter.GetTopicPartitionCountWithAdmin(ctx, adminClient)
}

// GetTopicPartitionDetailsWithAdmin 基于池化 AdminClient 获取 Topic 分区详情
func (s *Service) GetTopicPartitionDetailsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient) ([]TopicPartitionInfo, error) {
	return s.kafkaExporter.GetTopicPartitionDetailsWithAdmin(ctx, adminClient)
}

// GetTopicPartitionOffsetsWithAdmin 基于池化 AdminClient 获取 LogEndOffset
func (s *Service) GetTopicPartitionOffsetsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return s.kafkaExporter.GetTopicPartitionOffsetsWithAdmin(ctx, adminClient, topicPartitions)
}

// GetTopicPartitionStartOffsetsWithAdmin 基于池化 AdminClient 获取 LogStartOffset
func (s *Service) GetTopicPartitionStartOffsetsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return s.kafkaExporter.GetTopicPartitionStartOffsetsWithAdmin(ctx, adminClient, topicPartitions)
}

// GetConsumerGroupDescriptionsWithAdmin 基于池化 AdminClient 批量获取消费组描述
func (s *Service) GetConsumerGroupDescriptionsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient, groupIDs []string) (map[string]*ConsumerGroupDescription, error) {
	return s.kafkaExporter.GetConsumerGroupDescriptionsWithAdmin(ctx, adminClient, groupIDs)
}

// GetBrokerMetrics 从 JMX Exporter 获取 Broker 指标（集群聚合）
func (s *Service) GetBrokerMetrics(ctx context.Context, clusterID int64) (*BrokerMetrics, error) {
	cluster, err := s.clusterRepo.FindByID(ctx, clusterID)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster: %w", err)
	}

	if cluster.JMXExporterURLs == "" {
		return nil, ErrNoJMXExporterURL
	}

	urls := ParseJMXExporterURLs(cluster.JMXExporterURLs)
	if len(urls) == 0 {
		return nil, ErrNoJMXExporterURL
	}

	multiClient := NewMultiJMXClient(urls)
	return multiClient.GetAggregatedMetrics(ctx)
}

// TestJMXExporter 测试 JMX Exporter 连接
func (s *Service) TestJMXExporter(ctx context.Context, clusterID int64) error {
	cluster, err := s.clusterRepo.FindByID(ctx, clusterID)
	if err != nil {
		return fmt.Errorf("failed to get cluster: %w", err)
	}

	if cluster.JMXExporterURLs == "" {
		return ErrNoJMXExporterURL
	}

	urls := ParseJMXExporterURLs(cluster.JMXExporterURLs)
	if len(urls) == 0 {
		return ErrNoJMXExporterURL
	}

	// 测试第一个 URL 的连接
	client := NewJMXClient(urls[0])
	return client.HealthCheck(ctx)
}

// QueryMetricsRange 从 VictoriaMetrics 查询历史指标
func (s *Service) QueryMetricsRange(ctx context.Context, query string, start, end time.Time, step string) ([]byte, error) {
	if s.vmClient == nil || !s.vmClient.IsEnabled() {
		return nil, fmt.Errorf("victoriametrics is not configured")
	}
	return s.vmClient.QueryRange(ctx, query, start, end, step)
}

// QueryMetricsInstant 从 VictoriaMetrics 查询即时指标
func (s *Service) QueryMetricsInstant(ctx context.Context, query string) ([]byte, error) {
	if s.vmClient == nil || !s.vmClient.IsEnabled() {
		return nil, fmt.Errorf("victoriametrics is not configured")
	}
	return s.vmClient.QueryInstant(ctx, query)
}

// ============================================================
// HTTP Handlers
// ============================================================

// TopicPermissionChecker topic 级权限校验的最小接口（消费方接口，REQ-B5）。
// 由 *auth.PermissionService 满足：其 CheckTopicPermission 实现「管理员放行（超管全放行、
// 集群管理员按集群授权放行）、普通用户需 user_topic_permission 授权」，
// 与 message_service.go QueryMessages 的 topic 权限语义完全同源，此处直接复用。
type TopicPermissionChecker interface {
	CheckTopicPermission(ctx context.Context, userID, clusterID int64, topicName string) (bool, error)
}

// Handler HTTP 处理器
type Handler struct {
	svc       *Service
	topicPerm TopicPermissionChecker // 可选；nil 时 topic 查询一律拒绝（fail-closed）
}

// NewHandler 创建监控处理器。
// permissionSvc 为可变参数注入（保持 monitor.NewHandler(svc) 旧调用点编译兼容）；
// 路由装配传入 *auth.PermissionService 后启用 batch-query 的 topic 级权限校验（REQ-B5）。
func NewHandler(svc *Service, permissionSvc ...TopicPermissionChecker) *Handler {
	h := &Handler{svc: svc}
	if len(permissionSvc) > 0 {
		h.topicPerm = permissionSvc[0]
	}
	return h
}

// GetClusterMetrics 处理获取集群指标请求
func (h *Handler) GetClusterMetrics(c *gin.Context) {
	clusterID, err := parseInt64Param(c.Param("id"))
	if err != nil {
		c.JSON(400, gin.H{"error": "invalid cluster id"})
		return
	}

	logger.Info("GetClusterMetrics called", "cluster_id", clusterID)
	ctx, cancel := context.WithTimeout(c.Request.Context(), 25*time.Second)
	defer cancel()
	metrics, err := h.svc.GetClusterMetrics(ctx, clusterID)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, metrics)
}

// GetConsumerGroupLags 处理获取消费者组 Lag 请求
func (h *Handler) GetConsumerGroupLags(c *gin.Context) {
	clusterID, err := parseInt64Param(c.Param("id"))
	if err != nil {
		c.JSON(400, gin.H{"error": "invalid cluster id"})
		return
	}

	groups, err := h.svc.GetConsumerGroupLags(c.Request.Context(), clusterID)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, gin.H{
		"data": groups,
	})
}

// GetConsumerGroupInfo 处理获取单个消费者组详情请求
func (h *Handler) GetConsumerGroupInfo(c *gin.Context) {
	clusterID, err := parseInt64Param(c.Param("id"))
	if err != nil {
		c.JSON(400, gin.H{"error": "invalid cluster id"})
		return
	}

	groupID := c.Query("group")
	if groupID == "" {
		c.JSON(400, gin.H{"error": "group parameter is required"})
		return
	}

	info, err := h.svc.GetConsumerGroupInfo(c.Request.Context(), clusterID, groupID)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, info)
}

// GetBrokerMetrics 处理获取 Broker 指标请求
func (h *Handler) GetBrokerMetrics(c *gin.Context) {
	clusterID, err := parseInt64Param(c.Param("id"))
	if err != nil {
		c.JSON(400, gin.H{"error": "invalid cluster id"})
		return
	}

	metrics, err := h.svc.GetBrokerMetrics(c.Request.Context(), clusterID)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, metrics)
}

// BrokerOverviewItem Broker 总览信息
type BrokerOverviewItem struct {
	BrokerID      int     `json:"broker_id"`
	BrokerHost    string  `json:"broker_host"`
	LeaderCount   int     `json:"leader_count"`
	ReplicaCount  int     `json:"replica_count"`
	LeaderPercent float64 `json:"leader_percent"`
	IsController  bool    `json:"is_controller"`
}

// BrokerOverviewResponse Broker 总览响应
type BrokerOverviewResponse struct {
	Data []BrokerOverviewItem `json:"data"`
}

// vmQueryResult VM 查询结果
type vmQueryResult struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  [2]interface{}    `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// GetBrokerOverview 获取 Broker 总览数据
func (h *Handler) GetBrokerOverview(c *gin.Context) {
	clusterID, err := parseInt64Param(c.Param("id"))
	if err != nil {
		c.JSON(400, gin.H{"error": "invalid cluster id"})
		return
	}

	clusterIDStr := strconv.FormatInt(clusterID, 10)

	// 查询 broker_info、leader_count、replica_count、active_controller
	queries := map[string]string{
		"info":       fmt.Sprintf(`kafka_broker_info{cluster_id="%s"}`, clusterIDStr),
		"leader":     fmt.Sprintf(`kafka_broker_leader_count{cluster_id="%s"}`, clusterIDStr),
		"replica":    fmt.Sprintf(`kafka_broker_replica_count{cluster_id="%s"}`, clusterIDStr),
		"controller": fmt.Sprintf(`kafka_controller_kafkacontroller_activecontrollercount{cluster_id="%s"}`, clusterIDStr),
	}

	// 并行查询
	type queryResult struct {
		name   string
		result *vmQueryResult
	}

	resultCh := make(chan queryResult, len(queries))
	for name, query := range queries {
		go func(n, q string) {
			data, err := h.svc.QueryMetricsInstant(c.Request.Context(), q)
			if err != nil {
				resultCh <- queryResult{name: n, result: nil}
				return
			}
			var res vmQueryResult
			if err := json.Unmarshal(data, &res); err != nil {
				resultCh <- queryResult{name: n, result: nil}
				return
			}
			resultCh <- queryResult{name: n, result: &res}
		}(name, query)
	}

	// 收集结果
	results := make(map[string]*vmQueryResult)
	for i := 0; i < len(queries); i++ {
		r := <-resultCh
		results[r.name] = r.result
	}

	// 解析 broker 信息
	type brokerData struct {
		host       string
		leader     int
		replica    int
		controller bool
	}
	brokers := make(map[string]*brokerData)

	// 从 broker_info 获取 broker 列表
	if info := results["info"]; info != nil {
		for _, r := range info.Data.Result {
			id := r.Metric["broker_id"]
			if id == "" {
				continue
			}
			if _, exists := brokers[id]; !exists {
				brokers[id] = &brokerData{
					host: r.Metric["broker_host"],
				}
			}
		}
	}

	// leader count
	if leader := results["leader"]; leader != nil {
		for _, r := range leader.Data.Result {
			id := r.Metric["broker_id"]
			if b, ok := brokers[id]; ok {
				if v, err := parseFloat(r.Value[1]); err == nil {
					b.leader = int(v)
				}
			}
		}
	}

	// replica count
	if replica := results["replica"]; replica != nil {
		for _, r := range replica.Data.Result {
			id := r.Metric["broker_id"]
			if b, ok := brokers[id]; ok {
				if v, err := parseFloat(r.Value[1]); err == nil {
					b.replica = int(v)
				}
			}
		}
	}

	// controller
	if controller := results["controller"]; controller != nil {
		for _, r := range controller.Data.Result {
			id := r.Metric["broker_id"]
			if b, ok := brokers[id]; ok {
				if v, err := parseFloat(r.Value[1]); err == nil {
					b.controller = v > 0
				}
			}
		}
	}

	// 构建响应
	var items []BrokerOverviewItem
	// 计算集群 Leader 总数，用于每个 Broker 的 Leader Percent
	totalLeader := 0
	for _, b := range brokers {
		totalLeader += b.leader
	}
	for id, b := range brokers {
		brokerID, _ := strconv.Atoi(id)
		leaderPercent := 0.0
		if totalLeader > 0 {
			leaderPercent = float64(b.leader) / float64(totalLeader) * 100
		}
		items = append(items, BrokerOverviewItem{
			BrokerID:      brokerID,
			BrokerHost:    b.host,
			LeaderCount:   b.leader,
			ReplicaCount:  b.replica,
			LeaderPercent: leaderPercent,
			IsController:  b.controller,
		})
	}

	// 按 broker_id 排序
	sort.Slice(items, func(i, j int) bool {
		return items[i].BrokerID < items[j].BrokerID
	})

	c.JSON(200, BrokerOverviewResponse{Data: items})
}

// parseFloat 解析 VM value 字段
func parseFloat(v interface{}) (float64, error) {
	switch val := v.(type) {
	case string:
		return strconv.ParseFloat(val, 64)
	case float64:
		return val, nil
	default:
		return 0, fmt.Errorf("cannot parse %v", v)
	}
}

// parseInt64Param 解析 int64 参数
func parseInt64Param(param string) (int64, error) {
	var result int64
	_, err := fmt.Sscanf(param, "%d", &result)
	return result, err
}

// ============================================================
// Batch Query（批量查询 + 内存缓存）
// ============================================================

// batchQueryItemV2 单个查询请求（白名单 key + 结构化参数，禁止裸 PromQL，REQ-B1）
type batchQueryItemV2 struct {
	ID      string            `json:"id"`
	Key     string            `json:"key"`
	Start   int64             `json:"start"`
	End     int64             `json:"end"`
	Step    string            `json:"step"`
	Instant bool              `json:"instant"`
	Args    map[string]string `json:"args"`
}

// batchQueryRequestV2 批量查询请求
type batchQueryRequestV2 struct {
	Queries []batchQueryItemV2 `json:"queries"`
}

// batch-query 资源上限（REQ-B3）
const (
	// maxBatchQueries 单次批量查询条数上限
	// 2026-12-11：50 → 64。BrokerMonitor 实际发送 53 条（43 范围 + 10 即时卡），
	// 50 上限会把整批请求 400，页面所有图表空（仅 Broker 总览独立调用不受影响）。
	maxBatchQueries = 64
	// maxBatchQueryPoints 单条 range 查询点数上限：(end-start)/step ≤ 2000
	maxBatchQueryPoints = 2000
	// maxVMQueryConcurrency 服务端对 VM 的并发查询上限
	maxVMQueryConcurrency = 4
	// maxBatchQueryRange 单条查询时间范围上限（35 天，覆盖前端 30d 视图）
	maxBatchQueryRange = 35 * 24 * time.Hour
)

// batchQueryError 单条查询失败响应（部分成功模型，REQ-A3：错误不进缓存）
type batchQueryError struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	// Detail 失败细节（upstream=VM 原始错误；bad_request=失败原因），前端可展示
	Detail string `json:"detail,omitempty"`
}

// vmStatusEnvelope 解析 VM 响应顶层 status（仅 success 入缓存）
type vmStatusEnvelope struct {
	Status string `json:"status"`
}

// metricsCache 全局 VM 查询缓存（30 秒 TTL）
var metricsCache = cache.NewMemoryCache(30 * time.Second)

// init 确保缓存初始化
func init() {
	if metricsCache == nil {
		metricsCache = cache.NewMemoryCache(30 * time.Second)
	}
}

// BatchQueryMetrics 批量查询指标 v2（design §3 D2）。
// 请求体仅含白名单 key + 结构化参数，PromQL 由服务端注册表生成（REQ-B1）；
// 路由 :id 即集群 id，RequireClusterAccess 据此真正生效（REQ-B2）；
// 校验失败的查询单条返回 bad_request，未授权 topic 返回 forbidden（部分成功模型，REQ-B5）；
// 仅 status=success 的结果写入缓存，上游失败不缓存（REQ-A3）；对 VM 的并发查询有界（REQ-B3）。
func (h *Handler) BatchQueryMetrics(c *gin.Context) {
	clusterID, err := parseInt64Param(c.Param("id"))
	if err != nil {
		c.JSON(400, gin.H{"error": "invalid cluster id"})
		return
	}

	var req batchQueryRequestV2
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(400, gin.H{"error": "invalid request body"})
		return
	}
	if len(req.Queries) == 0 {
		c.JSON(400, gin.H{"error": "queries is empty"})
		return
	}
	if len(req.Queries) > maxBatchQueries {
		c.JSON(400, gin.H{"error": fmt.Sprintf("too many queries: %d (max %d)", len(req.Queries), maxBatchQueries)})
		return
	}

	// 结果 id 是 map 键：空/重复 id 属客户端契约错误，整体 400
	seenIDs := make(map[string]struct{}, len(req.Queries))
	for _, item := range req.Queries {
		if item.ID == "" {
			c.JSON(400, gin.H{"error": "query id is required"})
			return
		}
		if _, dup := seenIDs[item.ID]; dup {
			c.JSON(400, gin.H{"error": "duplicate query id: " + item.ID})
			return
		}
		seenIDs[item.ID] = struct{}{}
	}

	userID := middleware.GetUserID(c)
	ctx := c.Request.Context()
	results := make(map[string]interface{}, len(req.Queries))
	failedCount := 0

	// ---- 阶段 1：逐条校验 + 渲染 + topic 权限（单条失败不影响其余条）----
	type pendingQuery struct {
		promql   string
		start    time.Time
		end      time.Time
		step     string
		instant  bool
		cacheKey string
		ids      []string
	}
	pending := make([]*pendingQuery, 0, len(req.Queries))
	pendingByKey := make(map[string]*pendingQuery, len(req.Queries))

	for i := range req.Queries {
		item := &req.Queries[i]
		var renderedPromql string
		fail := func(errorType string, detail ...string) {
			// 防御：部分调用点不传 detail（如未注册 key），空切片直接取 [0] 会 panic（存量 bug 修复）
			var d string
			if len(detail) > 0 {
				d = detail[0]
			}
			if renderedPromql == "" && d != "" {
				renderedPromql = d
			}
			results[item.ID] = batchQueryError{Status: "error", ErrorType: errorType, Detail: d}
			failedCount++
			logger.Warn("batch query item failed",
				"component", "monitor",
				"cluster_id", clusterID,
				"id", item.ID,
				"key", item.Key,
				"promql", renderedPromql,
				"error_type", errorType,
				"detail", d)
		}

		def, ok := Registry[item.Key]
		if !ok {
			logger.Warn("batch query: unregistered metric key", "key", item.Key)
			fail("bad_request")
			continue
		}

		// 集群以路由 :id 为准，覆盖客户端同名注入；其余参数原样传递
		args := make(map[string]string, len(item.Args)+1)
		for k, v := range item.Args {
			args[k] = v
		}
		args["cluster"] = strconv.FormatInt(clusterID, 10)

		promql, berr := BuildQuery(item.Key, args)
		if berr != nil {
			logger.Warn("batch query: build failed", "key", item.Key, "error", berr)
			fail("bad_request", item.Key)
			continue
		}
		renderedPromql = promql

		start, end, step := time.Unix(item.Start, 0), time.Unix(item.End, 0), item.Step
		if !item.Instant {
			if item.End <= item.Start || end.Sub(start) > maxBatchQueryRange {
				fail("bad_request")
				continue
			}
			stepSec, serr := StepSeconds(step)
			if serr != nil {
				fail("bad_request")
				continue
			}
			points := (end.Unix() - start.Unix() + stepSec - 1) / stepSec
			if points > maxBatchQueryPoints {
				fail("bad_request")
				continue
			}
		} else {
			// 即时查询忽略 start/end/step
			start, end, step = time.Time{}, time.Time{}, ""
		}

		// topic 级权限（REQ-B5，fail-closed）：仅注册表声明 topic 参数的 key 需要
		if _, needsTopic := def.Args["topic"]; needsTopic {
			topic := args["topic"]
			allowed := false
			if h.topicPerm != nil && topic != "" {
				allowed, err = h.topicPerm.CheckTopicPermission(ctx, userID, clusterID, topic)
				if err != nil {
					// 校验出错视为拒绝（fail-closed）
					logger.Warn("batch query: topic permission check failed", "topic", topic, "error", err)
					allowed = false
				}
			}
			if !allowed {
				fail("forbidden")
				continue
			}
		}

		// 去重键 = 渲染后 promql + 生效窗口（args 不同 → promql 不同，天然去重；
		// 即时查询忽略窗口，统一以零值参与键，避免同查询因假窗口不同而重复执行）
		cacheKey := fmt.Sprintf("v2:%t|%s|%d|%d|%s", item.Instant, promql, start.Unix(), end.Unix(), step)
		if p, ok := pendingByKey[cacheKey]; ok {
			p.ids = append(p.ids, item.ID)
			continue
		}
		p := &pendingQuery{
			promql:   promql,
			start:    start,
			end:      end,
			step:     step,
			instant:  item.Instant,
			cacheKey: cacheKey,
			ids:      []string{item.ID},
		}
		pendingByKey[cacheKey] = p
		pending = append(pending, p)
	}

	// ---- 并发执行：缓存命中优先；VM 查询受信号量约束（≤4）----
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, maxVMQueryConcurrency)

	for _, p := range pending {
		wg.Add(1)
		go func(p *pendingQuery) {
			defer wg.Done()

			// 缓存命中（仅 success 结果曾入缓存）
			if cached, err := metricsCache.Get(ctx, p.cacheKey); err == nil && cached != nil {
				if data, ok := cached.([]byte); ok {
					mu.Lock()
					for _, id := range p.ids {
						results[id] = json.RawMessage(data)
					}
					mu.Unlock()
				}
				return
			}

			sem <- struct{}{}
			defer func() { <-sem }()

			// 等待信号量期间同 key 可能已被其他请求填入缓存（双检）
			if cached, gerr := metricsCache.Get(ctx, p.cacheKey); gerr == nil && cached != nil {
				if data, ok := cached.([]byte); ok {
					mu.Lock()
					for _, id := range p.ids {
						results[id] = json.RawMessage(data)
					}
					mu.Unlock()
				}
				return
			}

			var result []byte
			var qErr error
			if p.instant {
				result, qErr = h.svc.QueryMetricsInstant(ctx, p.promql)
			} else {
				result, qErr = h.svc.QueryMetricsRange(ctx, p.promql, p.start, p.end, p.step)
			}
			if qErr != nil {
				logger.Warn("batch query: upstream failed", "promql", p.promql, "error", qErr)
				mu.Lock()
				for _, id := range p.ids {
					results[id] = batchQueryError{Status: "error", ErrorType: "upstream", Detail: qErr.Error()}
					failedCount++
				}
				mu.Unlock()
				return
			}

			// 仅 success 入缓存（REQ-A3：错误结果不缓存，避免一次抖动固化 30s）
			var env vmStatusEnvelope
			if uerr := json.Unmarshal(result, &env); uerr != nil || env.Status != "success" {
				logger.Warn("batch query: upstream returned non-success envelope", "promql", p.promql)
				mu.Lock()
				for _, id := range p.ids {
					results[id] = batchQueryError{Status: "error", ErrorType: "upstream", Detail: "vm returned non-success status"}
					failedCount++
				}
				mu.Unlock()
				return
			}
			_ = metricsCache.Set(ctx, p.cacheKey, result, 0)

			mu.Lock()
			for _, id := range p.ids {
				results[id] = json.RawMessage(result)
			}
			mu.Unlock()
		}(p)
	}
	wg.Wait()

	if failedCount > 0 {
		logger.Warn("BatchQueryMetrics partial failure",
			"component", "monitor",
			"cluster_id", clusterID,
			"total", len(req.Queries),
			"failed", failedCount)
	}

	c.JSON(200, gin.H{"results": results})
}

// ============================================================
// Dashboard VM Data（Dashboard / Cluster 扩展复用）
// ============================================================

// DashboardVMData Dashboard 所需的 VM 聚合数据
// 注意：此类型与 dashboard 包中的同名类型字段一致，但分属不同包，
// dashboard 包通过 VMAggregator 接口引用此类型
type DashboardVMData struct {
	TotalBrokers         int
	TotalPartitions      int
	CGTotal              int
	CGLag                int64
	BrokerCountByCluster map[int64]int // cluster_id -> current broker_count
	CGDetails            []CGDetail    // per-cluster consumer group details
}

// CGDetail 消费者组详情
type CGDetail struct {
	ClusterID   int64  `json:"cluster_id"`
	ClusterName string `json:"cluster_name"`
	GroupID     string `json:"group_id"`
	Topic       string `json:"topic"`
	TotalLag    int64  `json:"total_lag"`
	MemberCount int    `json:"member_count"`
}

// dashboardVMCache Dashboard VM 聚合数据缓存（30s TTL）
var dashboardVMCache = cache.NewMemoryCache(30 * time.Second)

const dashboardVMCacheKey = "monitor:dashboard_vm_data"

// adminBrokerCountsCache AdminClient 兜底 broker 计数缓存（15s TTL）。
// 连不上的集群也按 0 缓存，避免接口轮询反复等待坏集群超时
var adminBrokerCountsCache = cache.NewMemoryCache(15 * time.Second)

const adminBrokerCountsCacheKey = "monitor:admin_broker_counts"

// GetDashboardVMData 获取 Dashboard 所需的 VM 聚合数据
// 一次调用内并发查 6 组 PromQL，30s 内存缓存
func (s *Service) GetDashboardVMData(ctx context.Context, clusterIDs []int64) *DashboardVMData {
	if s.vmClient == nil || !s.vmClient.IsEnabled() {
		return nil
	}

	// VM 聚合查询 20s 内完成；单条 PromQL 最多等待 5s，超时后使用其余结果。
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()

	// 缓存 key 必须包含实际集群范围，不能让不同页面/权限批次复用同一份聚合数据。
	cacheClusterIDs := append([]int64(nil), clusterIDs...)
	sort.Slice(cacheClusterIDs, func(i, j int) bool { return cacheClusterIDs[i] < cacheClusterIDs[j] })
	dashboardCacheKey := fmt.Sprintf("%s:%v", dashboardVMCacheKey, cacheClusterIDs)

	// 检查缓存
	if cached, err := dashboardVMCache.Get(ctx, dashboardCacheKey); err == nil && cached != nil {
		if data, ok := cached.([]byte); ok {
			var d DashboardVMData
			if err := json.Unmarshal(data, &d); err == nil {
				return &d
			}
		}
	}

	// 构建 cluster_id 正则选择器
	idStrs := make([]string, len(clusterIDs))
	for i, id := range clusterIDs {
		idStrs[i] = strconv.FormatInt(id, 10)
	}
	clusterSelector := strings.Join(idStrs, "|")

	// 6 组并发 PromQL 查询
	type queryResult struct {
		name string
		data []byte
		err  error
	}

	queries := map[string]string{
		"brokers_total":    fmt.Sprintf(`sum(kafka_broker_info{app="kmanager",cluster_id=~"%s"}) by (cluster_id)`, clusterSelector),
		"partitions_total": fmt.Sprintf(`sum(kafka_topic_partition_replicas{app="kmanager",cluster_id=~"%s"})`, clusterSelector),
		"cg_total":         fmt.Sprintf(`count(count(kafka_consumergroup_lag{app="kmanager",cluster_id=~"%s"}) by (consumergroup,cluster_id))`, clusterSelector),
		"cg_lag":           fmt.Sprintf(`sum(kafka_consumergroup_lag{app="kmanager",cluster_id=~"%s"})`, clusterSelector),
		"cg_details":       fmt.Sprintf(`kafka_consumergroup_lag{app="kmanager",cluster_id=~"%s"}`, clusterSelector),
	}

	resultCh := make(chan queryResult, len(queries))
	for name, query := range queries {
		go func(n, q string) {
			queryCtx, cancelQuery := context.WithTimeout(ctx, 5*time.Second)
			defer cancelQuery()
			data, err := s.vmClient.QueryInstant(queryCtx, q)
			resultCh <- queryResult{name: n, data: data, err: err}
		}(name, query)
	}

	results := make(map[string][]byte)
	for i := 0; i < len(queries); i++ {
		r := <-resultCh
		if r.err != nil {
			logger.Warn("VM query failed", "name", r.name, "error", r.err)
			continue
		}
		results[r.name] = r.data
	}

	// 解析结果
	brokersByCluster := parseVMValuesByClusterInt64(results["brokers_total"])

	totalBrokers := 0
	for _, bc := range brokersByCluster {
		totalBrokers += bc
	}
	totalPartitions := 0
	if data, ok := results["partitions_total"]; ok {
		totalPartitions = sumVMInstantValues(data)
	}
	cgTotal := 0
	if data, ok := results["cg_total"]; ok {
		cgTotal = sumVMInstantValues(data)
	}
	var cgLag int64
	if data, ok := results["cg_lag"]; ok {
		cgLag = int64(sumVMInstantValues(data))
	}

	// 解析 per-cluster consumer group details
	var cgDetails []CGDetail
	if data, ok := results["cg_details"]; ok {
		cgDetails = parseCGDetails(data)
	}

	vmData := &DashboardVMData{
		TotalBrokers:         totalBrokers,
		TotalPartitions:      totalPartitions,
		CGTotal:              cgTotal,
		CGLag:                cgLag,
		BrokerCountByCluster: brokersByCluster,
		CGDetails:            cgDetails,
	}

	// 写入缓存
	if data, err := json.Marshal(vmData); err == nil {
		_ = dashboardVMCache.Set(ctx, dashboardCacheKey, data, 0)
	}

	return vmData
}

// ClusterStats 聚合集群 Broker 数量和实时健康状态。
type ClusterStats struct {
	BrokerCounts     map[int64]int
	HealthStatusByID map[int64]string
}

// GetClusterStats 使用 Dashboard 共用的 VM 快照获取列表卡片数据。
// Kafka AdminClient 直连不在列表请求中同步执行，避免单个慢集群拖住整页。
func (s *Service) GetClusterStats(ctx context.Context, clusterIDs []int64) ClusterStats {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	stats := ClusterStats{
		BrokerCounts:     make(map[int64]int, len(clusterIDs)),
		HealthStatusByID: make(map[int64]string, len(clusterIDs)),
	}

	dbHealth := s.GetClustersHealthStatusFromDB(ctx, clusterIDs)
	vmData := s.GetDashboardVMData(ctx, clusterIDs)
	for _, id := range clusterIDs {
		if vmData != nil {
			if count, ok := vmData.BrokerCountByCluster[id]; ok {
				stats.BrokerCounts[id] = count
			}
		}
		if status := dbHealth[id]; status != "" {
			stats.HealthStatusByID[id] = status
		} else {
			stats.HealthStatusByID[id] = string(models.ClusterHealthUnknown)
		}
	}

	return stats
}

// GetClustersHealthStatusFromDB 从数据库读取集群健康态（快速路径，不直连 Kafka）。
func (s *Service) GetClustersHealthStatusFromDB(ctx context.Context, clusterIDs []int64) map[int64]string {
	result := make(map[int64]string, len(clusterIDs))
	if len(clusterIDs) == 0 {
		return result
	}

	if healthRepo, ok := s.clusterRepo.(repository.ClusterHealthRepository); ok {
		statuses, err := healthRepo.GetHealthStatuses(ctx, clusterIDs)
		if err != nil {
			logger.Warn("Failed to read cluster health statuses", "error", err)
		}
		for _, id := range clusterIDs {
			if status := statuses[id]; status != "" {
				result[id] = string(status)
			} else {
				result[id] = string(models.ClusterHealthUnknown)
			}
		}
		return result
	}

	// Compatibility fallback for repository implementations without the batch interface.
	for _, id := range clusterIDs {
		if s.clusterRepo == nil {
			result[id] = string(models.ClusterHealthUnknown)
			continue
		}
		cluster, err := s.clusterRepo.FindByID(ctx, id)
		if err != nil || cluster == nil || cluster.HealthStatus == "" {
			result[id] = string(models.ClusterHealthUnknown)
			continue
		}
		result[id] = string(cluster.HealthStatus)
	}
	return result
}

func (s *Service) loadPersistedHealthStatuses(ctx context.Context, clusterIDs []int64) map[int64]string {
	healthCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return s.GetClustersHealthStatusFromDB(healthCtx, clusterIDs)
}

// GetClustersHealthStatus 批量获取集群健康状态，统一返回 Collector 落库快照。
// adminBrokerCounts 保留为兼容参数；健康态不再由请求线程直连 Kafka 推断。
func (s *Service) GetClustersHealthStatus(ctx context.Context, clusterIDs []int64, _ ...map[int64]int) map[int64]string {
	return s.GetClustersHealthStatusFromDB(ctx, clusterIDs)
}

// GetAdminClientBrokerCounts 通过 AdminClient 直接查询各集群的 broker 数量
// 不依赖 VM，当 VM 不可达时作为兜底数据源。
// 有结果缓存（15s TTL）：同一批集群的多个调用方（健康状态/broker 数）共享一次直连，
// 避免对下线集群重复等待超时拖垮 dashboard / 集群列表接口
func (s *Service) GetAdminClientBrokerCounts(ctx context.Context, clusterIDs []int64) map[int64]int {
	result := make(map[int64]int, len(clusterIDs))

	type brokerResult struct {
		clusterID int64
		count     int
	}

	// 缓存 key 包含实际集群范围，避免列表页、Dashboard 分批复用彼此数据。
	cacheClusterIDs := append([]int64(nil), clusterIDs...)
	sort.Slice(cacheClusterIDs, func(i, j int) bool { return cacheClusterIDs[i] < cacheClusterIDs[j] })
	adminCacheKey := fmt.Sprintf("%s:%v", adminBrokerCountsCacheKey, cacheClusterIDs)

	// 尝试命中缓存
	missing := make([]int64, 0, len(clusterIDs))
	cachedCounts := make(map[int64]int, len(clusterIDs))
	if cached, err := adminBrokerCountsCache.Get(ctx, adminCacheKey); err == nil && cached != nil {
		if data, ok := cached.([]byte); ok {
			_ = json.Unmarshal(data, &cachedCounts)
		}
	}
	for _, id := range clusterIDs {
		if c, ok := cachedCounts[id]; ok {
			if c > 0 {
				result[id] = c
			}
			continue
		}
		missing = append(missing, id)
	}

	if len(missing) == 0 {
		return result
	}

	ch := make(chan brokerResult, len(missing))
	for _, id := range missing {
		go func(clusterID int64) {
			// 收紧 per-cluster 超时：下线集群（TCP 不通）10s 即可判定，
			// 不让单个坏集群拖满整个接口的等待时间
			cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			meta, err := s.kafkaExporter.GetClusterMetadata(cctx, clusterID)
			if err == nil && meta != nil {
				ch <- brokerResult{clusterID: clusterID, count: len(meta.Brokers)}
			} else {
				ch <- brokerResult{clusterID: clusterID, count: 0}
			}
		}(id)
	}

	newCounts := make(map[int64]int, len(missing))
	for i := 0; i < len(missing); i++ {
		r := <-ch
		if r.count > 0 {
			result[r.clusterID] = r.count
			newCounts[r.clusterID] = r.count
		} else {
			// 连不上的集群也缓存（记 0），短期内不再重复直连
			newCounts[r.clusterID] = 0
		}
	}

	// 合并写回缓存（与此前缓存内容取并集，仅刷新本次查询的集群）
	merged := make(map[int64]int, len(cachedCounts)+len(newCounts))
	for k, v := range cachedCounts {
		merged[k] = v
	}
	for k, v := range newCounts {
		merged[k] = v
	}
	if data, err := json.Marshal(merged); err == nil {
		_ = adminBrokerCountsCache.Set(ctx, adminCacheKey, data, 0)
	}

	return result
}

// GetBrokerCountByCluster 批量获取集群 broker 数量
// adminCounts 可选：若调用方已获取 AdminClient 兜底结果则传入复用
func (s *Service) GetBrokerCountByCluster(ctx context.Context, clusterIDs []int64, adminCountsOpt ...map[int64]int) map[int64]int {
	result := make(map[int64]int, len(clusterIDs))

	if s.vmClient != nil && s.vmClient.IsEnabled() {
		vmData := s.GetDashboardVMData(ctx, clusterIDs)
		if vmData != nil {
			for _, id := range clusterIDs {
				if bc, ok := vmData.BrokerCountByCluster[id]; ok {
					result[id] = bc
				}
			}
		}
	}

	// VM 没覆盖到的集群，用 AdminClient 直连补充
	if len(result) < len(clusterIDs) {
		var adminCounts map[int64]int
		if len(adminCountsOpt) > 0 && adminCountsOpt[0] != nil {
			adminCounts = adminCountsOpt[0]
		} else {
			adminCounts = s.GetAdminClientBrokerCounts(ctx, clusterIDs)
		}
		for _, id := range clusterIDs {
			if _, ok := result[id]; !ok {
				if ac, ok2 := adminCounts[id]; ok2 {
					result[id] = ac
				}
			}
		}
	}

	return result
}

// sumVMInstantValues 解析 VM instant query返回值并求和
func sumVMInstantValues(data []byte) int {
	if data == nil {
		return 0
	}
	var result vmQueryResult
	if err := json.Unmarshal(data, &result); err != nil {
		return 0
	}
	total := 0
	for _, r := range result.Data.Result {
		if len(r.Value) >= 2 {
			if v, err := parseFloatValue(r.Value[1]); err == nil {
				total += int(v)
			}
		}
	}
	return total
}

// parseVMValuesByClusterStr 解析 VM instant query，按 cluster_id(string) 返回 map
func parseVMValuesByClusterStr(data []byte) map[string]float64 {
	result := make(map[string]float64)
	if data == nil {
		return result
	}
	var vmResult vmQueryResult
	if err := json.Unmarshal(data, &vmResult); err != nil {
		return result
	}
	for _, r := range vmResult.Data.Result {
		cid := r.Metric["cluster_id"]
		if cid == "" {
			continue
		}
		if len(r.Value) >= 2 {
			if v, err := parseFloatValue(r.Value[1]); err == nil {
				result[cid] = v
			}
		}
	}
	return result
}

// parseVMValuesByClusterInt64 解析 VM instant query，按 cluster_id(int64) 返回 map
func parseVMValuesByClusterInt64(data []byte) map[int64]int {
	result := make(map[int64]int)
	if data == nil {
		return result
	}
	var vmResult vmQueryResult
	if err := json.Unmarshal(data, &vmResult); err != nil {
		return result
	}
	for _, r := range vmResult.Data.Result {
		cidStr := r.Metric["cluster_id"]
		if cidStr == "" {
			continue
		}
		cid, err := strconv.ParseInt(cidStr, 10, 64)
		if err != nil {
			continue
		}
		if len(r.Value) >= 2 {
			if v, err := parseFloatValue(r.Value[1]); err == nil {
				result[cid] = int(v)
			}
		}
	}
	return result
}

// parseFloatValue 解析 VM value 字段为 float64
func parseFloatValue(v interface{}) (float64, error) {
	switch val := v.(type) {
	case string:
		return strconv.ParseFloat(val, 64)
	case float64:
		return val, nil
	default:
		return 0, fmt.Errorf("cannot parse %v", v)
	}
}

// parseCGDetails 解析 consumer group lag 详情
func parseCGDetails(data []byte) []CGDetail {
	if data == nil {
		return nil
	}
	var vmResult vmQueryResult
	if err := json.Unmarshal(data, &vmResult); err != nil {
		return nil
	}

	// 按 (cluster_id, group, topic) 聚合 lag
	type cgKey struct {
		clusterID int64
		groupID   string
		topic     string
	}
	aggregated := make(map[cgKey]*CGDetail)

	for _, r := range vmResult.Data.Result {
		cidStr := r.Metric["cluster_id"]
		groupID := r.Metric["consumergroup"]
		topic := r.Metric["topic"]
		if cidStr == "" || groupID == "" {
			continue
		}
		cid, err := strconv.ParseInt(cidStr, 10, 64)
		if err != nil {
			continue
		}
		lag := int64(0)
		if len(r.Value) >= 2 {
			if v, err := parseFloatValue(r.Value[1]); err == nil {
				lag = int64(v)
			}
		}
		key := cgKey{clusterID: cid, groupID: groupID, topic: topic}
		if existing, ok := aggregated[key]; ok {
			existing.TotalLag += lag
		} else {
			aggregated[key] = &CGDetail{
				ClusterID: cid,
				GroupID:   groupID,
				Topic:     topic,
				TotalLag:  lag,
			}
		}
	}

	result := make([]CGDetail, 0, len(aggregated))
	for _, d := range aggregated {
		result = append(result, *d)
	}
	return result
}
