package monitor

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
	"kafka-management-platform/pkg/encryption"
	"kafka-management-platform/pkg/kafka"

	"github.com/IBM/sarama"
)

// ConsumerGroupInfo 消费者组信息
type ConsumerGroupInfo struct {
	GroupID  string         `json:"group_id"`
	State    string         `json:"state"`
	Members  int            `json:"member_count"`
	TotalLag int64          `json:"total_lag"`
	Topics   []TopicLagInfo `json:"topics"`
	// LagAvailable 可用性标记（REQ-A1 / Task 7.3）：
	// true=该组本轮全部分区 offset 拉取成功；false=本轮存在拉取失败，
	// 失败分区的 lag 序列已在采集侧跳过（不产出 0 值伪装序列）。
	LagAvailable bool `json:"lag_available"`
}

// ConsumerGroupDescription 消费组的完整描述（状态机/成员/协议），
// 成员含 client-id、host、KIP-345 静态成员标记与分区分配
type ConsumerGroupDescription struct {
	GroupID      string                `json:"group_id"`
	State        string                `json:"state"`
	ProtocolType string                `json:"protocol_type"`
	Protocol     string                `json:"protocol"`
	Members      []ConsumerGroupMember `json:"members"`
}

// ConsumerGroupMember 消费组成员
type ConsumerGroupMember struct {
	MemberID        string             `json:"member_id"`
	ClientID        string             `json:"client_id"`
	ClientHost      string             `json:"client_host"`
	GroupInstanceID string             `json:"group_instance_id"` // KIP-345 静态成员 ID（空为动态成员）
	IsStatic        bool               `json:"is_static"`
	Assignment      map[string][]int32 `json:"assignment"` // topic -> partitions
}

// GetConsumerGroupDescriptions 批量获取消费组完整描述
func (s *KafkaExporterService) GetConsumerGroupDescriptions(ctx context.Context, clusterID int64, groupIDs []string) (map[string]*ConsumerGroupDescription, error) {
	if len(groupIDs) == 0 {
		return map[string]*ConsumerGroupDescription{}, nil
	}

	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	descs, err := runAdminQuery(ctx, adminClient, func() ([]*sarama.GroupDescription, error) {
		return adminClient.DescribeConsumerGroups(groupIDs)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to describe consumer groups: %w", err)
	}

	return buildConsumerGroupDescriptions(descs), nil
}

// GetConsumerGroupDescriptionsWithAdmin 基于池化共享 AdminClient 批量获取消费组描述（Task 11.1）。
func (s *KafkaExporterService) GetConsumerGroupDescriptionsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient, groupIDs []string) (map[string]*ConsumerGroupDescription, error) {
	if len(groupIDs) == 0 {
		return map[string]*ConsumerGroupDescription{}, nil
	}

	descs, err := runPooledQuery(ctx, func() ([]*sarama.GroupDescription, error) {
		return adminClient.DescribeConsumerGroups(groupIDs)
	})
	if err != nil {
		return nil, fmt.Errorf("failed to describe consumer groups: %w", err)
	}

	return buildConsumerGroupDescriptions(descs), nil
}

// buildConsumerGroupDescriptions 将 sarama 组描述转换为对外结构（纯转换，可复用）。
func buildConsumerGroupDescriptions(descs []*sarama.GroupDescription) map[string]*ConsumerGroupDescription {
	result := make(map[string]*ConsumerGroupDescription, len(descs))
	for _, d := range descs {
		if d.ErrorCode != 0 {
			continue
		}
		desc := &ConsumerGroupDescription{
			GroupID:      d.GroupId,
			State:        d.State,
			ProtocolType: d.ProtocolType,
			Protocol:     d.Protocol,
			Members:      make([]ConsumerGroupMember, 0, len(d.Members)),
		}
		for memberID, m := range d.Members {
			member := ConsumerGroupMember{
				MemberID:   memberID,
				ClientID:   m.ClientId,
				ClientHost: m.ClientHost,
				Assignment: make(map[string][]int32),
			}
			if m.GroupInstanceId != nil && *m.GroupInstanceId != "" {
				member.GroupInstanceID = *m.GroupInstanceId
				member.IsStatic = true
			}
			if assignment, err := m.GetMemberAssignment(); err == nil && assignment != nil {
				for topic, partitions := range assignment.Topics {
					sorted := append([]int32(nil), partitions...)
					// 排序保证展示与指纹稳定
					sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
					member.Assignment[topic] = sorted
				}
			}
			desc.Members = append(desc.Members, member)
		}
		result[d.GroupId] = desc
	}
	return result
}

// TopicLagInfo Topic 级别的 Lag 信息
type TopicLagInfo struct {
	Topic         string             `json:"topic"`
	Partitions    []PartitionLagInfo `json:"partitions"`
	CurrentOffset int64              `json:"current_offset"`
	EndOffset     int64              `json:"end_offset"`
	Lag           int64              `json:"lag"`
}

// PartitionLagInfo 分区级别的 Lag 信息
type PartitionLagInfo struct {
	Partition     int32 `json:"partition"`
	CurrentOffset int64 `json:"current_offset"`
	EndOffset     int64 `json:"end_offset"`
	Lag           int64 `json:"lag"`
	LagSeconds    int64 `json:"lag_seconds"` // Lag 时间（秒），-1 表示无法计算
}

// TopicOffsetInfo Topic Offset 信息
type TopicOffsetInfo struct {
	Topic       string            `json:"topic"`
	Partitions  int32             `json:"partitions"`
	Replication int               `json:"replication"`
	Offsets     []PartitionOffset `json:"offsets"`
}

// PartitionOffset 分区 Offset
type PartitionOffset struct {
	Partition int32 `json:"partition"`
	Offset    int64 `json:"offset"`
}

// ClusterMetadataInfo 集群元数据信息
type ClusterMetadataInfo struct {
	Brokers    []BrokerInfo `json:"brokers"`
	Controller int32        `json:"controller"`
	TopicCount int          `json:"topic_count"`
}

// BrokerInfo Broker 信息
type BrokerInfo struct {
	ID   int32  `json:"id"`
	Host string `json:"host"`
	Port int32  `json:"port"`
	Rack string `json:"rack"` // Broker 机架信息
}

// CollectorFailureStats 采集失败计数（并发安全，Task 7.1）。
// 供后续自指标任务（Task 12）读取并写入 kmanager_collector_* 序列；
// 本任务只负责累加，不接入 /metrics 或 VM 写入。
type CollectorFailureStats struct {
	endOffsetFetchFailures atomic.Int64 // 分区 end-offset 拉取失败（该分区本轮不产出 lag 序列）次数
	groupMetaFailures      atomic.Int64 // 组级描述/offset 拉取失败（该组本轮不产出任何 lag 序列）次数
	partitionOffsetSkips   atomic.Int64 // 分区 offset 拉取失败而跳过的分区 offset 序列条数（collector 写路径）
}

// packageFailureStats 全局失败计数器实例
var packageFailureStats = &CollectorFailureStats{}

// FailureStats 返回全局采集失败计数器（Task 12 自指标接入点）
func FailureStats() *CollectorFailureStats { return packageFailureStats }

// EndOffsetFetchFailures 分区 end-offset 拉取失败累计次数
func (s *CollectorFailureStats) EndOffsetFetchFailures() int64 {
	return s.endOffsetFetchFailures.Load()
}

// GroupMetaFailures 组级元数据/offset 拉取失败累计次数
func (s *CollectorFailureStats) GroupMetaFailures() int64 { return s.groupMetaFailures.Load() }

// PartitionOffsetSkips 分区 offset 拉取失败累计跳过的序列条数
func (s *CollectorFailureStats) PartitionOffsetSkips() int64 { return s.partitionOffsetSkips.Load() }

// RecordEndOffsetFetchFailure 记一次分区 end-offset 拉取失败（该分区本轮不产出 lag 序列）
func (s *CollectorFailureStats) RecordEndOffsetFetchFailure() { s.endOffsetFetchFailures.Add(1) }

// RecordGroupMetaFailure 记一次组级拉取失败（该组本轮不产出任何 lag 序列）
func (s *CollectorFailureStats) RecordGroupMetaFailure() { s.groupMetaFailures.Add(1) }

// RecordPartitionOffsetSkips 记 n 条因分区 offset 拉取失败而跳过的 offset 序列
func (s *CollectorFailureStats) RecordPartitionOffsetSkips(n int64) { s.partitionOffsetSkips.Add(n) }

// KafkaExporterService 内置 Kafka Exporter 服务
type KafkaExporterService struct {
	clusterRepo     repository.ClusterRepository
	encryptionSvc   *encryption.Service
	kerberosBaseDir string
}

// NewKafkaExporterService 创建内置 Kafka Exporter 服务
func NewKafkaExporterService(
	clusterRepo repository.ClusterRepository,
	encryptionSvc *encryption.Service,
	kerberosBaseDir string,
) *KafkaExporterService {
	return &KafkaExporterService{
		clusterRepo:     clusterRepo,
		encryptionSvc:   encryptionSvc,
		kerberosBaseDir: kerberosBaseDir,
	}
}

// getAdminClient 获取 AdminClient
func (s *KafkaExporterService) getAdminClient(ctx context.Context, clusterID int64) (*kafka.AdminClient, error) {
	cluster, authConfigJSON, err := s.resolveClusterAuth(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	connectStart := time.Now()
	logger.Debug("Creating Kafka AdminClient", "cluster_id", clusterID, "cluster_name", cluster.ClusterName)
	client, err := kafka.NewAdminClientWithKerberosContext(ctx, cluster, authConfigJSON, s.kerberosBaseDir)
	if err != nil {
		logger.Warn("Kafka AdminClient creation failed", "cluster_id", clusterID, "cluster_name", cluster.ClusterName, "elapsed", time.Since(connectStart), "error", err)
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	logger.Debug("Kafka AdminClient creation finished", "cluster_id", clusterID, "cluster_name", cluster.ClusterName, "elapsed", time.Since(connectStart))
	return client, nil
}

// resolveClusterAuth 读取集群与解密认证配置（供 getAdminClient 与 collector 池化路径共用，Task 11.1）
func (s *KafkaExporterService) resolveClusterAuth(ctx context.Context, clusterID int64) (*models.Cluster, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}

	cluster, err := s.clusterRepo.FindByID(ctx, clusterID)
	if err != nil {
		return nil, "", fmt.Errorf("failed to get cluster: %w", err)
	}

	var authConfigJSON string
	if cluster.AuthConfig != "" {
		decrypted, err := s.encryptionSvc.DecryptString(cluster.AuthConfig)
		if err != nil {
			return nil, "", fmt.Errorf("failed to decrypt auth config: %w", err)
		}
		authConfigJSON = decrypted
	}
	return cluster, authConfigJSON, nil
}

// CreateAdminClientForCluster 为指定集群创建独立 AdminClient（调用方负责 Close）。
// 供 collector 连接池使用（Task 11.1 / design D8），复用本服务的集群解析与 Kerberos 逻辑。
func (s *KafkaExporterService) CreateAdminClientForCluster(ctx context.Context, clusterID int64) (*kafka.AdminClient, error) {
	return s.getAdminClient(ctx, clusterID)
}

// runPooledQuery 与 runAdminQuery 相同的超时可放弃语义，但不关闭 client——
// 供 collector 池化 AdminClient（Task 11.1）复用：client 生命周期归池所有，
// 到期放弃结果即可（sarama 自身超时兜底，池由 TestConnection+轮换自愈）。
func runPooledQuery[T any](ctx context.Context, query func() (T, error)) (T, error) {
	return runCancelableQuery(ctx, func() {}, query)
}

// GetClusterMetadata 获取集群元数据
func (s *KafkaExporterService) GetClusterMetadata(ctx context.Context, clusterID int64) (*ClusterMetadataInfo, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	return runAdminQuery(ctx, adminClient, s.describeClusterMetadata(adminClient))
}

// GetClusterMetadataWithAdmin 基于池化共享 AdminClient 查询元数据（Task 11.1）。
// 不创建也不关闭 client（生命周期归 collector 池所有）。
func (s *KafkaExporterService) GetClusterMetadataWithAdmin(ctx context.Context, adminClient *kafka.AdminClient) (*ClusterMetadataInfo, error) {
	return runPooledQuery(ctx, s.describeClusterMetadata(adminClient))
}

// describeClusterMetadata 元数据查询体（describe cluster + list topics）
func (s *KafkaExporterService) describeClusterMetadata(adminClient *kafka.AdminClient) func() (*ClusterMetadataInfo, error) {
	return func() (*ClusterMetadataInfo, error) {
		brokers, controllerID, err := adminClient.DescribeCluster()
		if err != nil {
			return nil, fmt.Errorf("failed to describe cluster: %w", err)
		}

		// 获取 Topic 列表
		topics, err := adminClient.ListTopics()
		if err != nil {
			return nil, fmt.Errorf("failed to list topics: %w", err)
		}

		var brokerInfos []BrokerInfo
		for _, b := range brokers {
			// 解析 Addr() 获取 host 和 port
			// Addr() 返回格式为 "host:port"
			host, port := parseBrokerAddr(b.Addr())
			brokerInfos = append(brokerInfos, BrokerInfo{
				ID:   b.ID(),
				Host: host,
				Port: port,
				Rack: b.Rack(),
			})
		}

		return &ClusterMetadataInfo{
			Brokers:    brokerInfos,
			Controller: controllerID,
			TopicCount: len(topics),
		}, nil
	}
}

// runAdminQuery closes the client when its caller's deadline expires, interrupting
// synchronous Sarama calls that do not accept a context.
func runAdminQuery[T any](ctx context.Context, adminClient *kafka.AdminClient, query func() (T, error)) (T, error) {
	var closeOnce sync.Once
	closeClient := func() {
		closeOnce.Do(func() { _ = adminClient.Close() })
	}
	return runCancelableQuery(ctx, closeClient, query)
}

func runCancelableQuery[T any](ctx context.Context, closeClient func(), query func() (T, error)) (T, error) {
	type queryResult struct {
		value T
		err   error
	}

	if err := ctx.Err(); err != nil {
		go closeClient()
		var zero T
		return zero, err
	}

	results := make(chan queryResult, 1)
	go func() {
		value, err := query()
		results <- queryResult{value: value, err: err}
	}()

	select {
	case result := <-results:
		closeClient()
		return result.value, result.err
	case <-ctx.Done():
		go closeClient()
		var zero T
		return zero, ctx.Err()
	}
}

// ListConsumerGroups 列出所有消费者组
func (s *KafkaExporterService) ListConsumerGroups(ctx context.Context, clusterID int64) ([]string, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	defer adminClient.Close()

	groups, err := adminClient.ListConsumerGroups()
	if err != nil {
		return nil, fmt.Errorf("failed to list consumer groups: %w", err)
	}

	var groupIDs []string
	for id := range groups {
		groupIDs = append(groupIDs, id)
	}
	return groupIDs, nil
}

// GetConsumerGroupInfo 获取消费者组详情
func (s *KafkaExporterService) GetConsumerGroupInfo(ctx context.Context, clusterID int64, groupID string) (*ConsumerGroupInfo, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	defer adminClient.Close()

	// 1. 描述消费者组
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

	// 2. 获取消费者组 Offset
	offsetResp, err := adminClient.ListConsumerGroupOffsets(groupID, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to list consumer group offsets: %w", err)
	}

	// 3. 收集需要查询 EndOffset 的 Topic 分区
	topicPartitions := make(map[string][]int32)
	consumerOffsets := make(map[string]map[int32]int64) // topic -> partition -> offset

	for topic, partitions := range offsetResp.Blocks {
		consumerOffsets[topic] = make(map[int32]int64)
		for partition, block := range partitions {
			if block.Offset >= 0 {
				consumerOffsets[topic][partition] = block.Offset
				topicPartitions[topic] = append(topicPartitions[topic], partition)
			}
		}
	}

	// 4. 批量获取 LogEndOffset
	endOffsets, err := adminClient.GetTopicPartitionOffsetsContext(ctx, topicPartitions)
	if err != nil {
		logger.Warn("Error getting topic end offsets", "error", err)
	}

	// 5. 计算每个 Topic 的 Lag。
	// 失败语义与采集路径一致（design §4.1）：endOffsets 缺失的分区视为本轮拉取失败，
	// 跳过该分区（不产出 lag=0 伪装数据），组级 lag_available=false。
	info := buildConsumerGroupInfos(
		[]*sarama.GroupDescription{desc},
		map[string]map[string]map[int32]int64{groupID: consumerOffsets},
		endOffsets,
		nil,
		adminClient.CalculateConsumerGroupLagSeconds,
	)[0]
	info.GroupID = groupID

	return info, nil
}

// GetAllConsumerGroupLags 获取所有消费者组的 Lag（内置 Kafka Exporter 核心功能）
func (s *KafkaExporterService) GetAllConsumerGroupLags(ctx context.Context, clusterID int64) ([]*ConsumerGroupInfo, error) {
	logger.Info("Getting all consumer group lags", "cluster_id", clusterID)

	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	return runAdminQuery(ctx, adminClient, func() ([]*ConsumerGroupInfo, error) {
		return s.getAllConsumerGroupLags(ctx, adminClient, clusterID)
	})
}

// GetAllConsumerGroupLagsWithAdmin 基于池化共享 AdminClient 获取所有消费者组 Lag（Task 11.1）。
// 不创建也不关闭 client（生命周期归 collector 池所有）。
func (s *KafkaExporterService) GetAllConsumerGroupLagsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient, clusterID int64) ([]*ConsumerGroupInfo, error) {
	logger.Info("Getting all consumer group lags (pooled admin)", "cluster_id", clusterID)
	return runPooledQuery(ctx, func() ([]*ConsumerGroupInfo, error) {
		return s.getAllConsumerGroupLags(ctx, adminClient, clusterID)
	})
}

func (s *KafkaExporterService) getAllConsumerGroupLags(ctx context.Context, adminClient *kafka.AdminClient, clusterID int64) ([]*ConsumerGroupInfo, error) {
	// 1. 列出所有消费者组
	groups, err := adminClient.ListConsumerGroups()
	if err != nil {
		return nil, fmt.Errorf("failed to list consumer groups: %w", err)
	}

	logger.Info("Found consumer groups", "cluster_id", clusterID, "count", len(groups))

	// 2. 批量描述消费者组
	groupIDs := make([]string, 0, len(groups))
	for id := range groups {
		groupIDs = append(groupIDs, id)
	}

	if len(groupIDs) == 0 {
		return []*ConsumerGroupInfo{}, nil
	}

	descs, err := adminClient.DescribeConsumerGroups(groupIDs)
	if err != nil {
		return nil, fmt.Errorf("failed to describe consumer groups: %w", err)
	}

	// 3. 组级并发（≤ maxGroupConcurrency，design D8/REQ-F2）拉取各组 offsets。
	// 失败语义与迁移前一致：拉取失败的组不写入 groupOffsets，
	// 由 buildConsumerGroupInfos 标记 lag_available=false（lag_up=0）。
	type groupOffsetsResult struct {
		groupID string
		offsets map[string]map[int32]int64
		fetchOK bool
	}
	described := make([]*sarama.GroupDescription, 0, len(descs))
	for _, desc := range descs {
		if desc.ErrorCode != 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		described = append(described, desc)
	}
	offsetResults := make(chan *groupOffsetsResult, len(described))
	runBounded(ctx, maxLagConcurrency, len(described), func(i int) {
		desc := described[i]
		offsetResp, err := adminClient.ListConsumerGroupOffsets(desc.GroupId, nil)
		if err != nil {
			logger.Warn("Error getting offsets for group", "cluster_id", clusterID, "group", desc.GroupId, "error", err)
			offsetResults <- &groupOffsetsResult{groupID: desc.GroupId}
			return
		}
		offsets := make(map[string]map[int32]int64, len(offsetResp.Blocks))
		for topic, partitions := range offsetResp.Blocks {
			offsets[topic] = make(map[int32]int64)
			for partition, block := range partitions {
				if block.Offset >= 0 {
					offsets[topic][partition] = block.Offset
				}
			}
		}
		offsetResults <- &groupOffsetsResult{groupID: desc.GroupId, offsets: offsets, fetchOK: true}
	})
	close(offsetResults)

	groupOffsets := make(map[string]map[string]map[int32]int64, len(described)) // group -> topic -> partition -> offset
	topicPartitions := make(map[string][]int32)
	for r := range offsetResults {
		if !r.fetchOK {
			continue
		}
		groupOffsets[r.groupID] = r.offsets
		for topic, partitions := range r.offsets {
			for partition := range partitions {
				topicPartitions[topic] = append(topicPartitions[topic], partition)
			}
		}
	}

	// 4. 批量获取所有 Topic 分区的 LogEndOffset。
	// 失败语义（REQ-A1）：AdminClient 仅回填拉取成功的分区，结果 map 中缺失的
	// 分区即为本轮拉取失败（不再静默吞掉），下游跳过该分区的 lag 序列，
	// 不再以 end=0 钳出 lag=0 伪装数据。
	endOffsets, err := adminClient.GetTopicPartitionOffsetsContext(ctx, topicPartitions)
	if err != nil {
		logger.Warn("Error getting topic end offsets", "cluster_id", clusterID, "error", err)
	}

	// 4.1 批量获取所有 Topic 分区的 LogStartOffset（用于判断消费 offset 是否已过期）
	oldestOffsets := make(map[string]map[int32]int64)
	if oldestOffsetsRaw, err := adminClient.GetTopicPartitionStartOffsetsContext(ctx, topicPartitions); err == nil {
		oldestOffsets = oldestOffsetsRaw
	}

	// 5. 计算每个消费者组的 Lag（失败语义集中在 buildConsumerGroupInfos）。
	// lag_seconds 已并入组级并发阶段预计算（design D8/REQ-F2：不再每分区串行二次 RPC），
	// buildConsumerGroupInfos 通过纯查表 fn 消费预计算结果。
	lagSecondsMap := precomputeLagSeconds(ctx, adminClient, groupOffsets, endOffsets, oldestOffsets, maxLagConcurrency)
	lagSecondsOf := func(topic string, partition int32, currentOffset, endOffset int64) (int64, error) {
		if sec, ok := lagSecondsMap[lagSecondsKey(topic, partition, currentOffset)]; ok {
			return sec, nil
		}
		return -1, fmt.Errorf("lag seconds not computed for %s/%d@%d", topic, partition, currentOffset)
	}

	endOffsetFailuresBefore := FailureStats().EndOffsetFetchFailures()
	result := buildConsumerGroupInfos(descs, groupOffsets, endOffsets, oldestOffsets, lagSecondsOf)
	if skipped := FailureStats().EndOffsetFetchFailures() - endOffsetFailuresBefore; skipped > 0 {
		logger.Warn("Consumer group lag collection skipped partitions with failed end-offset fetch",
			"cluster_id", clusterID, "skipped_partitions", skipped)
	}

	logger.Info("Processed consumer groups", "cluster_id", clusterID, "count", len(result))
	return result, nil
}

// maxLagConcurrency lag 采集阶段（组级 offsets / lag_seconds 预计算）的并发上限（design D8 / REQ-F2）
const maxLagConcurrency = 8

// runBounded 以 ≤limit 并发执行 count 个任务（design D8/REQ-F2）。
// 返回运行期间实际达到的最大并发数（供并发上限单测断言）。ctx 取消时不再派发剩余任务。
func runBounded(ctx context.Context, limit, count int, fn func(i int)) int {
	if limit <= 0 {
		limit = 1
	}
	sem := make(chan struct{}, limit)
	var mu sync.Mutex
	cur, maxInFlight := 0, 0
	var wg sync.WaitGroup
	for i := 0; i < count; i++ {
		if err := ctx.Err(); err != nil {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()
			mu.Lock()
			cur++
			if cur > maxInFlight {
				maxInFlight = cur
			}
			mu.Unlock()
			fn(i)
			mu.Lock()
			cur--
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	return maxInFlight
}

// lagSecondsKey lag_seconds 预计算的去重键：lagSeconds 仅由 (topic, partition, currentOffset) 决定，
// 多个消费组共享同一分区同一 offset 时只计算一次
func lagSecondsKey(topic string, partition int32, currentOffset int64) string {
	return fmt.Sprintf("%s/%d/%d", topic, partition, currentOffset)
}

// precomputeLagSeconds 并发预计算各分区的 lag_seconds（≤limit，design D8/REQ-F2）。
// 仅对「lag>0 且 offset 未过期」的分区发 RPC（与 buildConsumerGroupInfos 的计算条件一致），
// 返回 map[topic]map[partition]map[currentOffset]seconds（-1 表示该分区计算失败）。
func precomputeLagSeconds(
	ctx context.Context,
	adminClient *kafka.AdminClient,
	groupOffsets map[string]map[string]map[int32]int64,
	endOffsets map[string]map[int32]int64,
	oldestOffsets map[string]map[int32]int64,
	limit int,
) map[string]int64 {
	type lagSecondsJob struct {
		topic         string
		partition     int32
		currentOffset int64
		endOffset     int64
		key           string
	}
	var jobs []lagSecondsJob
	seen := make(map[string]struct{})
	for _, topics := range groupOffsets {
		for topic, parts := range topics {
			for partition, currentOffset := range parts {
				endOffset, ok := endOffsets[topic][partition]
				if !ok {
					continue // end-offset 拉取失败：buildConsumerGroupInfos 会跳过并计数，无需 lag_seconds
				}
				lag := endOffset - currentOffset
				if lag <= 0 || currentOffset < 0 {
					continue
				}
				if oldest := oldestOffsets[topic][partition]; oldest >= 0 && currentOffset < oldest {
					continue // offset 已被日志清理，跳过计算（与原逻辑一致）
				}
				key := lagSecondsKey(topic, partition, currentOffset)
				if _, dup := seen[key]; dup {
					continue
				}
				seen[key] = struct{}{}
				jobs = append(jobs, lagSecondsJob{topic: topic, partition: partition, currentOffset: currentOffset, endOffset: endOffset, key: key})
			}
		}
	}

	results := make(map[string]int64, len(jobs))
	var mu sync.Mutex
	runBounded(ctx, limit, len(jobs), func(i int) {
		j := jobs[i]
		sec, err := adminClient.CalculateConsumerGroupLagSeconds(j.topic, j.partition, j.currentOffset, j.endOffset)
		if err != nil {
			sec = -1
		}
		mu.Lock()
		results[j.key] = sec
		mu.Unlock()
	})
	return results
}

// lagSecondsFunc 计算 lag 时间（秒）的函数签名（便于单测注入）
type lagSecondsFunc func(topic string, partition int32, currentOffset, endOffset int64) (int64, error)

// buildConsumerGroupInfos 基于已拉取的数据组装消费组 lag 信息（纯计算，可单测）。
// 失败语义契约（design §4.1 D3）：
//   - 描述失败（desc.ErrorCode != 0）：组级元数据失败，跳过该组全部 lag 序列并计数；
//   - 组 offsets 拉取失败（groupOffsets 无该组条目）：保留组条目但不产出任何 lag
//     序列，lag_available=false 并计数（供 lag_up=0 写入）；
//   - endOffsets 缺失的分区视为本轮 end-offset 拉取失败：该分区不产出任何 lag 序列
//     并计数（不再以 end=0 钳出 lag=0 伪装数据）；
//   - 负 lag 钳 0 仅作用于真实拉取成功的数据（时钟偏移/重复消费场景）。
func buildConsumerGroupInfos(
	descs []*sarama.GroupDescription,
	groupOffsets map[string]map[string]map[int32]int64,
	endOffsets map[string]map[int32]int64,
	oldestOffsets map[string]map[int32]int64,
	lagSecondsFn lagSecondsFunc,
) []*ConsumerGroupInfo {
	var result []*ConsumerGroupInfo

	for _, desc := range descs {
		if desc.ErrorCode != 0 {
			FailureStats().RecordGroupMetaFailure()
			logger.Warn("Error describing group", "group", desc.GroupId, "error_code", desc.ErrorCode)
			continue
		}

		info := &ConsumerGroupInfo{
			GroupID:      desc.GroupId,
			State:        desc.State,
			Members:      len(desc.Members),
			LagAvailable: true,
		}

		offsets, ok := groupOffsets[desc.GroupId]
		if !ok {
			// 组 offsets 拉取失败：不产出任何 lag 序列，标记不可用（lag_up=0）
			info.LagAvailable = false
			FailureStats().RecordGroupMetaFailure()
			result = append(result, info)
			continue
		}

		failedPartitions := 0
		topicLags := make(map[string]*TopicLagInfo)
		var totalLag int64

		for topic, partitions := range offsets {
			topicLag := &TopicLagInfo{
				Topic: topic,
			}

			for partition, currentOffset := range partitions {
				// 失败语义：endOffsets 缺失 = 本轮 end-offset 拉取失败，
				// 跳过该分区（不产出任何序列），不写入 lag=0 伪装数据
				endOffset, ok := int64(0), false
				if endOffsets[topic] != nil {
					endOffset, ok = endOffsets[topic][partition]
				}
				if !ok {
					failedPartitions++
					FailureStats().RecordEndOffsetFetchFailure()
					logger.Warn("End offset fetch failed, skipping partition lag",
						"group", desc.GroupId, "topic", topic, "partition", partition)
					continue
				}

				// 真实成功数据：负 lag（时钟偏移/重复消费）钳 0 保留
				lag := endOffset - currentOffset
				if lag < 0 {
					lag = 0
				}

				// 计算 LagSeconds（仅对有 Lag 的分区计算）
				lagSeconds := int64(-1) // -1 表示未计算或无法计算
				if lag > 0 && currentOffset >= 0 {
					// 检查 offset 是否在有效范围内
					oldest := int64(-1)
					if oldestOffsets[topic] != nil {
						oldest = oldestOffsets[topic][partition]
					}
					if oldest >= 0 && currentOffset < oldest {
						// offset 已过期（被日志清理删除），跳过计算
						lagSeconds = -1
					} else if lagSecondsFn != nil {
						ls, err := lagSecondsFn(topic, partition, currentOffset, endOffset)
						if err != nil {
							logger.Warn("Failed to calculate lag seconds", "topic", topic, "partition", partition, "error", err)
							lagSeconds = -1
						} else {
							lagSeconds = ls
						}
					}
				}

				partitionLag := PartitionLagInfo{
					Partition:     partition,
					CurrentOffset: currentOffset,
					EndOffset:     endOffset,
					Lag:           lag,
					LagSeconds:    lagSeconds,
				}

				topicLag.Partitions = append(topicLag.Partitions, partitionLag)
				topicLag.CurrentOffset += currentOffset
				topicLag.EndOffset += endOffset
				topicLag.Lag += lag
			}

			if len(topicLag.Partitions) > 0 {
				topicLags[topic] = topicLag
				totalLag += topicLag.Lag
			}
		}

		if failedPartitions > 0 {
			info.LagAvailable = false
		}

		// 转换为切片
		for _, tl := range topicLags {
			info.Topics = append(info.Topics, *tl)
		}
		info.TotalLag = totalLag

		result = append(result, info)
	}

	return result
}

// GetTopicOffsets 获取 Topic 的 Offset 信息
func (s *KafkaExporterService) GetTopicOffsets(ctx context.Context, clusterID int64, topicName string) (*TopicOffsetInfo, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	defer adminClient.Close()

	// 获取 Topic 详情
	topics, err := adminClient.ListTopics()
	if err != nil {
		return nil, fmt.Errorf("failed to list topics: %w", err)
	}

	detail, ok := topics[topicName]
	if !ok {
		return nil, fmt.Errorf("topic not found: %s", topicName)
	}

	info := &TopicOffsetInfo{
		Topic:       topicName,
		Partitions:  detail.NumPartitions,
		Replication: int(detail.ReplicationFactor),
	}

	// TODO: 获取每个分区的 Offset
	// 需要使用 sarama.SyncProducer 或其他方式获取 high watermark

	return info, nil
}

// GetTopicPartitionCount 获取 Topic 分区数
func (s *KafkaExporterService) GetTopicPartitionCount(ctx context.Context, clusterID int64) (map[string]int32, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	topics, err := runAdminQuery(ctx, adminClient, adminClient.ListTopics)
	if err != nil {
		return nil, fmt.Errorf("failed to list topics: %w", err)
	}

	result := make(map[string]int32)
	for name, detail := range topics {
		result[name] = detail.NumPartitions
	}

	return result, nil
}

// GetTopicPartitionCountWithAdmin 基于池化共享 AdminClient 查询 Topic 分区数（Task 11.1）。
// 不创建也不关闭 client。
func (s *KafkaExporterService) GetTopicPartitionCountWithAdmin(ctx context.Context, adminClient *kafka.AdminClient) (map[string]int32, error) {
	topics, err := runPooledQuery(ctx, adminClient.ListTopics)
	if err != nil {
		return nil, fmt.Errorf("failed to list topics: %w", err)
	}

	result := make(map[string]int32)
	for name, detail := range topics {
		result[name] = detail.NumPartitions
	}

	return result, nil
}

// GetTopicPartitionDetails 获取 Topic 分区详情（包括 Offset）
func (s *KafkaExporterService) GetTopicPartitionDetails(ctx context.Context, clusterID int64) ([]kafka.TopicPartitionInfo, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	return runAdminQuery(ctx, adminClient, adminClient.GetTopicPartitionDetails)
}

// GetTopicPartitionDetailsWithAdmin 基于池化共享 AdminClient 查询分区详情（Task 11.1）。
func (s *KafkaExporterService) GetTopicPartitionDetailsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient) ([]kafka.TopicPartitionInfo, error) {
	return runPooledQuery(ctx, adminClient.GetTopicPartitionDetails)
}

// GetTopicPartitionOffsets 获取 Topic 分区的 LogEndOffset
func (s *KafkaExporterService) GetTopicPartitionOffsets(ctx context.Context, clusterID int64, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	return runAdminQuery(ctx, adminClient, func() (map[string]map[int32]int64, error) {
		return adminClient.GetTopicPartitionOffsetsContext(ctx, topicPartitions)
	})
}

// GetTopicPartitionOffsetsWithAdmin 基于池化共享 AdminClient 获取 LogEndOffset（Task 11.1）。
func (s *KafkaExporterService) GetTopicPartitionOffsetsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return runPooledQuery(ctx, func() (map[string]map[int32]int64, error) {
		return adminClient.GetTopicPartitionOffsetsContext(ctx, topicPartitions)
	})
}

// GetTopicPartitionStartOffsets 获取 Topic 分区的 LogStartOffset（最旧偏移量）
func (s *KafkaExporterService) GetTopicPartitionStartOffsets(ctx context.Context, clusterID int64, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	adminClient, err := s.getAdminClient(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	return runAdminQuery(ctx, adminClient, func() (map[string]map[int32]int64, error) {
		return adminClient.GetTopicPartitionStartOffsetsContext(ctx, topicPartitions)
	})
}

// GetTopicPartitionStartOffsetsWithAdmin 基于池化共享 AdminClient 获取 LogStartOffset（Task 11.1）。
func (s *KafkaExporterService) GetTopicPartitionStartOffsetsWithAdmin(ctx context.Context, adminClient *kafka.AdminClient, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return runPooledQuery(ctx, func() (map[string]map[int32]int64, error) {
		return adminClient.GetTopicPartitionStartOffsetsContext(ctx, topicPartitions)
	})
}

// 内部使用的 sarama 类型别名（避免导出）
type _ = sarama.ConsumerGroup // 确保导入 sarama

// parseBrokerAddr 解析 Broker 地址，返回 host 和 port
// 输入格式: "host:port" 或 "host"
func parseBrokerAddr(addr string) (host string, port int32) {
	parts := strings.Split(addr, ":")
	if len(parts) == 2 {
		host = parts[0]
		if p, err := strconv.ParseInt(parts[1], 10, 32); err == nil {
			port = int32(p)
		}
	} else if len(parts) == 1 {
		host = parts[0]
		port = 9092 // 默认端口
	}
	return
}
