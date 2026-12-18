package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"

	"github.com/IBM/sarama"
	"github.com/xdg-go/scram"
)

var (
	// ErrInvalidAuthConfig 无效的认证配置
	ErrInvalidAuthConfig = errors.New("invalid auth config")
	// ErrUnsupportedAuthType 不支持的认证类型
	ErrUnsupportedAuthType = errors.New("unsupported auth type")

	// HostResolver 主机名解析函数（可选，用于 host_mappings 功能）
	// 默认返回原始主机名（走系统 DNS）
	HostResolver func(hostname string) string = func(hostname string) string { return hostname }

	// ClusterHostResolver 集群感知的主机名解析函数
	// 签名: (hostname, clusterName) -> resolvedIP
	// 优先查找集群专属映射，未命中回退全局映射
	ClusterHostResolver func(hostname, clusterName string) string
)

// resolvingDialer 自定义 Dialer，所有 TCP 连接都通过 HostResolver 解析主机名。
// 客户端初始化期间使用 initCtx，成功后切换为常规连接生命周期。
type resolvingDialer struct {
	resolver     func(string) string
	timeout      time.Duration
	initCtx      context.Context
	mu           sync.Mutex
	initializing bool
	initErr      error
	connections  map[net.Conn]struct{}
}

func (d *resolvingDialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}

// DialContext implements proxy.ContextDialer for Sarama code paths that support it.
func (d *resolvingDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	d.mu.Lock()
	initCtx := d.initCtx
	initializing := d.initializing
	initErr := d.initErr
	d.mu.Unlock()
	if initErr != nil {
		return nil, initErr
	}
	if initializing {
		var cancel context.CancelFunc
		ctx, cancel = mergeDialContexts(ctx, initCtx)
		defer cancel()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	resolved := host
	if d.resolver != nil {
		resolved = d.resolver(host)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if resolved != host {
		logger.Info("Dialer resolved host", "original", host, "resolved", resolved)
	}

	conn, err := (&net.Dialer{Timeout: d.timeout}).DialContext(ctx, network, net.JoinHostPort(resolved, port))
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if initializing {
		if err := initCtx.Err(); err != nil {
			_ = conn.Close()
			return nil, err
		}
	}

	d.mu.Lock()
	if d.initErr != nil {
		err = d.initErr
	} else if d.initializing {
		err = d.initCtx.Err()
		if err == nil {
			d.connections[conn] = struct{}{}
		}
	}
	d.mu.Unlock()
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}

func mergeDialContexts(ctx, initCtx context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(initCtx, cancel)
	return merged, func() {
		stop()
		cancel()
	}
}

func (d *resolvingDialer) closeInitializationConnections() {
	d.mu.Lock()
	connections := make([]net.Conn, 0, len(d.connections))
	for conn := range d.connections {
		connections = append(connections, conn)
	}
	d.connections = nil
	d.mu.Unlock()

	for _, conn := range connections {
		_ = conn.Close()
	}
}

func (d *resolvingDialer) finishInitialization(err error) {
	d.mu.Lock()
	d.initializing = false
	d.initErr = err
	connections := make([]net.Conn, 0, len(d.connections))
	for conn := range d.connections {
		connections = append(connections, conn)
	}
	d.connections = nil
	d.mu.Unlock()

	if err != nil {
		for _, conn := range connections {
			_ = conn.Close()
		}
	}
}

// AdminClient Kafka Admin 客户端封装
type AdminClient struct {
	admin   sarama.ClusterAdmin
	client  sarama.Client // 保存 Client 用于获取 offset
	config  *sarama.Config
	brokers []string // 解析后的 bootstrap 地址（供磁盘容量专用 client 复用）

	// 磁盘容量专用 client（懒加载）：sarama sendInternal 有本地版本闸门
	//（conf.Version 必须 >= 请求 requiredVersion，否则本地返回 ErrUnsupportedVersion，
	// 请求根本不上线）。全局 config 固定 V2_8_0_0 不能动（影响所有集群所有 API），
	// 故 DescribeLogDirs v4 走独立的 V3_3_0_0 client，认证/dialer 与主 client 同源。
	logDirsMu     sync.Mutex
	logDirsClient sarama.Client
	logDirsConfig *sarama.Config
}

// NewAdminClient 创建 Kafka Admin 客户端
// 根据集群配置创建支持不同认证方式的客户端。
func NewAdminClient(cluster *models.Cluster, authConfigJSON string) (*AdminClient, error) {
	return NewAdminClientContext(context.Background(), cluster, authConfigJSON)
}

// NewAdminClientContext 创建 Kafka Admin 客户端，并在初始建连期间遵守 ctx deadline。
func NewAdminClientContext(ctx context.Context, cluster *models.Cluster, authConfigJSON string) (*AdminClient, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0

	// 设置网络超时，防止 broker 半死状态（TCP 可连但不响应）导致采集永久挂起
	config.Net.DialTimeout = 10 * time.Second
	config.Net.ReadTimeout = 15 * time.Second
	config.Net.WriteTimeout = 15 * time.Second
	// 启用 TCP keepalive（sarama 默认 0=关闭）：清理半开连接（对端掉电/丢 RST 后永不释放）。
	// 注意：TCP keepalive 不计入 broker 的 connections.max.idle.ms 计时，
	// 拦不住 broker 对低活跃连接的空闲回收——那由 KeepAliveBrokers + 同步层重试兜底
	config.Net.KeepAlive = 60 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		config.Metadata.Timeout = time.Until(deadline)
		if config.Metadata.Timeout <= 0 {
			return nil, context.DeadlineExceeded
		}
	}

	// 创建集群感知的解析器
	// 如果 ClusterHostResolver 已注入且集群有名称，优先使用集群感知解析
	resolve := HostResolver
	if ClusterHostResolver != nil && cluster.ClusterName != "" {
		clusterName := cluster.ClusterName
		resolve = func(hostname string) string {
			return ClusterHostResolver(hostname, clusterName)
		}
	}

	dialer := &resolvingDialer{
		resolver:     resolve,
		timeout:      config.Net.DialTimeout,
		initCtx:      ctx,
		initializing: true,
		connections:  make(map[net.Conn]struct{}),
	}
	// 设置自定义 Proxy Dialer，让所有连接（包括 metadata 返回的 broker）都走 host mapping
	config.Net.Proxy.Enable = true
	config.Net.Proxy.Dialer = dialer

	// 配置认证方式
	if err := configureAuth(config, cluster.AuthType, authConfigJSON); err != nil {
		dialer.finishInitialization(err)
		return nil, fmt.Errorf("failed to configure auth: %w", err)
	}

	// 解析 Bootstrap Servers（通过 host mapping 解析主机名）
	brokers := strings.Split(cluster.BootstrapServers, ",")
	for i, broker := range brokers {
		if err := ctx.Err(); err != nil {
			dialer.finishInitialization(err)
			return nil, err
		}
		broker = strings.TrimSpace(broker)
		original := broker
		// 分离 host:port
		if idx := strings.LastIndex(broker, ":"); idx > 0 {
			host := broker[:idx]
			port := broker[idx:]
			resolved := resolve(host)
			brokers[i] = resolved + port
			if resolved != host {
				logger.Info("Host mapping resolved", "original", original, "resolved", brokers[i])
			}
		} else {
			brokers[i] = resolve(broker)
		}
	}

	if err := ctx.Err(); err != nil {
		dialer.finishInitialization(err)
		return nil, err
	}
	logger.Info("Connecting to Kafka brokers", "brokers", brokers)

	// Sarama 的 NewClient 本身不接受 context；通过 context-aware dialer
	// 并在 deadline 到期时关闭构造期间的连接，使同步构造可被及时打断。
	stopCancel := context.AfterFunc(ctx, dialer.closeInitializationConnections)
	client, err := sarama.NewClient(brokers, config)
	stopCancel()

	initializationErr := ctx.Err()
	if initializationErr == nil {
		initializationErr = err
	}
	dialer.finishInitialization(initializationErr)
	if err != nil {
		if client != nil {
			_ = client.Close()
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("failed to create client: %w", err)
	}
	if err := ctx.Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	// Metadata.Timeout only bounds Sarama's initial RefreshMetadata call here.
	// Do not retain the construction budget as a lifetime timeout on the client.
	config.Metadata.Timeout = 0

	admin, err := sarama.NewClusterAdminFromClient(client)
	if err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("failed to create cluster admin: %w", err)
	}
	if err := ctx.Err(); err != nil {
		_ = admin.Close()
		_ = client.Close()
		return nil, err
	}

	return &AdminClient{admin: admin, client: client, config: config, brokers: brokers}, nil
}

// TestConnection 测试 Kafka 集群连接
// 通过获取集群元数据来验证连接是否正常
func (c *AdminClient) TestConnection() error {
	// 尝试获取集群元数据
	_, _, err := c.admin.DescribeCluster()
	if err != nil {
		return fmt.Errorf("connection test failed: %w", err)
	}
	return nil
}

// KeepAliveBrokers 对客户端已知的每个 broker 各发送一个 ApiVersions 请求：
//  1. 重置 broker 端 connections.max.idle.ms（默认 600000=10min）空闲计时，防止
//     长期不被业务请求触到的连接被 broker 回收（下次使用时报 EOF/broken pipe）；
//  2. 顺带探活——对已失效的连接 Close 掉，让下次使用时重建新连接。
//
// 选 ApiVersions 而非元数据请求：响应只有 API 版本列表（几十字节级），无副作用。
// 常驻客户端（连接池复用）每轮同步前调用一次；短生命周期客户端无需调用。
func (c *AdminClient) KeepAliveBrokers() {
	req := &sarama.ApiVersionsRequest{}
	for _, broker := range c.client.Brokers() {
		if err := broker.Open(c.config); err != nil && err != sarama.ErrAlreadyConnected {
			continue
		}
		if _, err := broker.ApiVersions(req); err != nil {
			// 连接失效：关闭它，下次 broker.Open 会重新建连
			_ = broker.Close()
		}
	}
}

// ListTopics 列出所有 Topic
func (c *AdminClient) ListTopics() (map[string]sarama.TopicDetail, error) {
	return c.admin.ListTopics()
}

// CreateTopic 创建 Topic
func (c *AdminClient) CreateTopic(name string, detail *sarama.TopicDetail, validateOnly bool) error {
	return c.admin.CreateTopic(name, detail, validateOnly)
}

// DeleteTopic 删除 Topic
func (c *AdminClient) DeleteTopic(name string) error {
	return c.admin.DeleteTopic(name)
}

// CreateACL 创建 ACL 规则
func (c *AdminClient) CreateACL(resource sarama.Resource, acl sarama.Acl) error {
	return c.admin.CreateACL(resource, acl)
}

// DeleteACL 删除 ACL 规则
func (c *AdminClient) DeleteACL(filter sarama.AclFilter, validateOnly bool) ([]sarama.MatchingAcl, error) {
	return c.admin.DeleteACL(filter, validateOnly)
}

// ListACLs 列出 ACL 规则
func (c *AdminClient) ListACLs(filter sarama.AclFilter) ([]sarama.ResourceAcls, error) {
	return c.admin.ListAcls(filter)
}

// Close 关闭客户端连接
func (c *AdminClient) Close() error {
	c.logDirsMu.Lock()
	if c.logDirsClient != nil {
		_ = c.logDirsClient.Close()
		c.logDirsClient = nil
		c.logDirsConfig = nil
	}
	c.logDirsMu.Unlock()
	return c.admin.Close()
}

// CreateUser 创建 SCRAM 用户
func (c *AdminClient) CreateUser(username, password string, mechanism string) error {
	var iterations int32 = 8192
	var salt []byte = nil // 让 Kafka 自动生成 salt

	var scramMechanism sarama.ScramMechanismType
	switch mechanism {
	case "SCRAM-SHA-256":
		scramMechanism = sarama.SCRAM_MECHANISM_SHA_256
	case "SCRAM-SHA-512":
		scramMechanism = sarama.SCRAM_MECHANISM_SHA_512
	default:
		scramMechanism = sarama.SCRAM_MECHANISM_SHA_256
	}

	upsert := []sarama.AlterUserScramCredentialsUpsert{
		{
			Name:       username,
			Iterations: iterations,
			Salt:       salt,
			Password:   []byte(password),
			Mechanism:  scramMechanism,
		},
	}

	results, err := c.admin.UpsertUserScramCredentials(upsert)
	if err != nil {
		return err
	}

	if len(results) > 0 && results[0].ErrorCode != 0 {
		errMsg := "unknown error"
		if results[0].ErrorMessage != nil {
			errMsg = *results[0].ErrorMessage
		}
		return fmt.Errorf("failed to create user: %s", errMsg)
	}

	return nil
}

// DeleteUser 删除 SCRAM 用户
func (c *AdminClient) DeleteUser(username string, mechanism string) error {
	var scramMechanism sarama.ScramMechanismType
	switch mechanism {
	case "SCRAM-SHA-256":
		scramMechanism = sarama.SCRAM_MECHANISM_SHA_256
	case "SCRAM-SHA-512":
		scramMechanism = sarama.SCRAM_MECHANISM_SHA_512
	default:
		scramMechanism = sarama.SCRAM_MECHANISM_SHA_256
	}

	deletions := []sarama.AlterUserScramCredentialsDelete{
		{
			Name:      username,
			Mechanism: scramMechanism,
		},
	}

	results, err := c.admin.DeleteUserScramCredentials(deletions)
	if err != nil {
		return err
	}

	if len(results) > 0 && results[0].ErrorCode != 0 {
		errMsg := "unknown error"
		if results[0].ErrorMessage != nil {
			errMsg = *results[0].ErrorMessage
		}
		return fmt.Errorf("failed to delete user: %s", errMsg)
	}

	return nil
}

// ListUsers 列出所有 SCRAM 用户
func (c *AdminClient) ListUsers() ([]*sarama.DescribeUserScramCredentialsResult, error) {
	// 传入空数组表示列出所有用户
	results, err := c.admin.DescribeUserScramCredentials(nil)
	if err != nil {
		return nil, err
	}

	return results, nil
}

// DescribeUser 获取用户详情
func (c *AdminClient) DescribeUser(username string) (*sarama.DescribeUserScramCredentialsResult, error) {
	results, err := c.admin.DescribeUserScramCredentials([]string{username})
	if err != nil {
		return nil, err
	}

	if len(results) == 0 {
		return nil, fmt.Errorf("user not found: %s", username)
	}

	if results[0].ErrorCode != 0 {
		errMsg := "unknown error"
		if results[0].ErrorMessage != nil {
			errMsg = *results[0].ErrorMessage
		}
		return nil, fmt.Errorf("error describing user: %s", errMsg)
	}

	return results[0], nil
}

// ListConsumerGroups 列出所有消费者组
func (c *AdminClient) ListConsumerGroups() (map[string]string, error) {
	return c.admin.ListConsumerGroups()
}

// DescribeConsumerGroups 描述消费者组
func (c *AdminClient) DescribeConsumerGroups(groups []string) ([]*sarama.GroupDescription, error) {
	return c.admin.DescribeConsumerGroups(groups)
}

// ListConsumerGroupOffsets 列出消费者组的 Offset
func (c *AdminClient) ListConsumerGroupOffsets(group string, topicPartitions map[string][]int32) (*sarama.OffsetFetchResponse, error) {
	return c.admin.ListConsumerGroupOffsets(group, topicPartitions)
}

// DeleteConsumerGroupOffsets 删除消费者组的全部已提交 Offset（组清理第一步）。
// 仅对 Empty 状态的组有效；活跃组会被 coordinator 拒绝。
func (c *AdminClient) DeleteConsumerGroupOffsets(group string) error {
	// 先获取组已提交的全部 topic 分区
	offsetResp, err := c.admin.ListConsumerGroupOffsets(group, nil)
	if err != nil {
		return fmt.Errorf("failed to list group offsets: %w", err)
	}
	if len(offsetResp.Blocks) == 0 {
		return nil // 无已提交 offset，无需删除
	}

	topicPartitions := make(map[string][]int32, len(offsetResp.Blocks))
	for topic, partitions := range offsetResp.Blocks {
		for partition := range partitions {
			topicPartitions[topic] = append(topicPartitions[topic], partition)
		}
	}

	// sarama 只提供单分区删除接口，逐分区调用
	for topic, partitions := range topicPartitions {
		for _, partition := range partitions {
			if err := c.admin.DeleteConsumerGroupOffset(group, topic, partition); err != nil {
				return fmt.Errorf("failed to delete offset %s[%d]: %w", topic, partition, err)
			}
		}
	}
	return nil
}

// DeleteConsumerGroup 删除消费者组（要求组为 Empty 且已无已提交 offset）。
// 组在删除后进入 Dead 并被 coordinator 清理。
func (c *AdminClient) DeleteConsumerGroup(group string) error {
	return c.admin.DeleteConsumerGroup(group)
}

// DescribeCluster 描述集群
func (c *AdminClient) DescribeCluster() ([]*sarama.Broker, int32, error) {
	return c.admin.DescribeCluster()
}

// DescribeTopics 描述 Topic 详情
func (c *AdminClient) DescribeTopics(topics []string) ([]*sarama.TopicMetadata, error) {
	return c.admin.DescribeTopics(topics)
}

// DescribeTopicConfig 获取 Topic 配置
func (c *AdminClient) DescribeTopicConfig(topic string) ([]sarama.ConfigEntry, error) {
	return c.admin.DescribeConfig(sarama.ConfigResource{
		Type: sarama.TopicResource,
		Name: topic,
	})
}

// ListAllTopicMetadata 获取所有 Topic 的元数据
func (c *AdminClient) ListAllTopicMetadata() ([]*sarama.TopicMetadata, error) {
	// 传入 nil 表示获取所有 Topic
	return c.admin.DescribeTopics(nil)
}

// TopicPartitionInfo Topic 分区信息
type TopicPartitionInfo struct {
	Topic             string
	Partition         int32
	Leader            int32   // Leader Broker ID
	Replicas          []int32 // 副本列表
	ISR               []int32 // ISR 列表
	OfflineReplicas   []int32 // 离线副本列表
	LogEndOffset      int64   // 当前偏移量
	LogStartOffset    int64   // 最旧偏移量
	IsPreferredLeader bool    // 是否是首选 Leader
	UnderReplicated   bool    // 是否未同步
}

// GetTopicPartitionDetails 获取所有 Topic 的分区详情
func (c *AdminClient) GetTopicPartitionDetails() ([]TopicPartitionInfo, error) {
	// 获取所有 Topic 元数据
	topics, err := c.ListAllTopicMetadata()
	if err != nil {
		return nil, fmt.Errorf("failed to list topic metadata: %w", err)
	}

	var result []TopicPartitionInfo

	for _, topic := range topics {
		// 跳过内部 Topic
		if strings.HasPrefix(topic.Name, "__") {
			continue
		}

		for _, partition := range topic.Partitions {
			info := TopicPartitionInfo{
				Topic:           topic.Name,
				Partition:       partition.ID,
				Leader:          partition.Leader,
				Replicas:        partition.Replicas,
				ISR:             partition.Isr,
				OfflineReplicas: partition.OfflineReplicas,
			}

			// 判断是否是首选 Leader（首选 Leader 是 Replicas[0]）
			if len(partition.Replicas) > 0 && partition.Leader == partition.Replicas[0] {
				info.IsPreferredLeader = true
			}

			// 判断是否未同步（ISR 数量小于 Replicas 数量）
			if len(partition.Isr) < len(partition.Replicas) {
				info.UnderReplicated = true
			}

			result = append(result, info)
		}
	}

	return result, nil
}

// totalOffsetFetchError 全部分区 offset 拉取均失败时的错误（2026-12-11 修复）。
// 此前静默返回空 map + nil error：上层「失败分区跳过序列」语义会把整轮
// end-offset/lag 系列静默丢弃，采集侧无从判断是连接故障还是无数据。
// 有任一分区成功（部分成功）时返回 nil，上层按分区粒度跳过失败分区。
func totalOffsetFetchError(requested, succeeded int) error {
	if requested == 0 || succeeded > 0 {
		return nil
	}
	return fmt.Errorf("all %d partition offset fetches failed (connection or metadata error)", requested)
}

// GetTopicPartitionOffsets 获取 Topic 分区的 LogEndOffset
// 使用 sarama.Client 的 GetOffset 方法获取
func (c *AdminClient) GetTopicPartitionOffsets(topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return c.GetTopicPartitionOffsetsContext(context.Background(), topicPartitions)
}

// GetTopicPartitionOffsetsContext 获取分区末尾 offset，并在取消时停止后续分区查询。
func (c *AdminClient) GetTopicPartitionOffsetsContext(ctx context.Context, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	result := make(map[string]map[int32]int64)
	requested, succeeded := 0, 0

	for topic, partitions := range topicPartitions {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if result[topic] == nil {
			result[topic] = make(map[int32]int64)
		}
		for _, partition := range partitions {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			// 使用 sarama.Client 的 GetOffset 方法获取最新 offset
			// sarama.OffsetNewest = -1 表示获取最新的 offset
			offset, err := c.client.GetOffset(topic, partition, sarama.OffsetNewest)
			requested++
			if err != nil {
				if ctx.Err() != nil {
					return result, ctx.Err()
				}
				continue
			}
			result[topic][partition] = offset
			succeeded++
		}
	}

	if err := totalOffsetFetchError(requested, succeeded); err != nil {
		return result, err
	}

	return result, nil
}

// GetTopicPartitionStartOffsets 获取 Topic 分区的 LogStartOffset（最旧 offset）
// 使用 sarama.Client 的 GetOffset 方法获取
func (c *AdminClient) GetTopicPartitionStartOffsets(topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	return c.GetTopicPartitionStartOffsetsContext(context.Background(), topicPartitions)
}

// GetTopicPartitionStartOffsetsContext 获取分区起始 offset，并在取消时停止后续分区查询。
func (c *AdminClient) GetTopicPartitionStartOffsetsContext(ctx context.Context, topicPartitions map[string][]int32) (map[string]map[int32]int64, error) {
	result := make(map[string]map[int32]int64)
	requested, succeeded := 0, 0

	for topic, partitions := range topicPartitions {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if result[topic] == nil {
			result[topic] = make(map[int32]int64)
		}
		for _, partition := range partitions {
			if err := ctx.Err(); err != nil {
				return result, err
			}
			// sarama.OffsetOldest = -2 表示获取最旧的 offset
			offset, err := c.client.GetOffset(topic, partition, sarama.OffsetOldest)
			requested++
			if err != nil {
				if ctx.Err() != nil {
					return result, ctx.Err()
				}
				logger.Warn("Failed to get start offset", "topic", topic, "partition", partition, "error", err)
				continue
			}
			result[topic][partition] = offset
			succeeded++
		}
	}

	if err := totalOffsetFetchError(requested, succeeded); err != nil {
		return result, err
	}

	return result, nil
}

// configureAuth 配置 Kafka 认证方式
func configureAuth(config *sarama.Config, authType models.AuthType, authConfigJSON string) error {
	switch authType {
	case models.AuthTypeNone:
		// 无认证，不配置 SASL
		return nil

	case models.AuthTypePlaintext:
		// SASL_PLAINTEXT + PLAIN 机制，复用 configureSCRAM（默认 mechanism 为 PLAIN）
		return configureSCRAM(config, authConfigJSON)

	case models.AuthTypeSCRAM:
		return configureSCRAM(config, authConfigJSON)

	case models.AuthTypeKerberos:
		return configureKerberos(config, authConfigJSON)

	default:
		return ErrUnsupportedAuthType
	}
}

// configureSCRAM 配置 SASL 认证（支持 PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512）
func configureSCRAM(config *sarama.Config, authConfigJSON string) error {
	if authConfigJSON == "" {
		return ErrInvalidAuthConfig
	}

	var authConfig map[string]interface{}
	if err := json.Unmarshal([]byte(authConfigJSON), &authConfig); err != nil {
		return fmt.Errorf("failed to parse auth config: %w", err)
	}

	username, ok := authConfig["username"].(string)
	if !ok || username == "" {
		return fmt.Errorf("%w: missing username", ErrInvalidAuthConfig)
	}

	password, ok := authConfig["password"].(string)
	if !ok || password == "" {
		return fmt.Errorf("%w: missing password", ErrInvalidAuthConfig)
	}

	mechanism := "PLAIN"
	if m, ok := authConfig["mechanism"].(string); ok && m != "" {
		mechanism = m
	}

	// 固定使用 SASL_PLAINTEXT（无 TLS）
	config.Net.SASL.Enable = true
	config.Net.SASL.User = username
	config.Net.SASL.Password = password
	config.Net.TLS.Enable = false

	switch mechanism {
	case "PLAIN":
		config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	case "SCRAM-SHA-256":
		config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
		config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
			return &XDGSCRAMClient{HashGeneratorFcn: scram.SHA256}
		}
	case "SCRAM-SHA-512":
		config.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
		config.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
			return &XDGSCRAMClient{HashGeneratorFcn: scram.SHA512}
		}
	default:
		return fmt.Errorf("%w: unsupported SASL mechanism: %s", ErrInvalidAuthConfig, mechanism)
	}

	return nil
}

// configureKerberos 配置 Kerberos 认证
// authConfigJSON 包含以下字段：
// - principal: Kerberos 主体（如 user/hostname@REALM）
// - realm: Kerberos 域（可从 principal 解析）
// - service_name: 服务名称（默认 kafka）
// - krb5_conf_path: krb5.conf 文件完整路径（运行时写入的临时文件）
// - keytab_path: keytab 文件完整路径（运行时写入的临时文件）
func configureKerberos(config *sarama.Config, authConfigJSON string) error {
	if authConfigJSON == "" {
		return ErrInvalidAuthConfig
	}

	var authConfig map[string]interface{}
	if err := json.Unmarshal([]byte(authConfigJSON), &authConfig); err != nil {
		return fmt.Errorf("failed to parse auth config: %w", err)
	}

	principal, ok := authConfig["principal"].(string)
	if !ok || principal == "" {
		return fmt.Errorf("%w: missing principal", ErrInvalidAuthConfig)
	}

	// 优先使用显式提供的 realm，否则从 principal 解析
	realm, _ := authConfig["realm"].(string)
	if realm == "" {
		// 从 principal 中提取 realm（格式：user@REALM 或 user/hostname@REALM）
		atIndex := -1
		for i := len(principal) - 1; i >= 0; i-- {
			if principal[i] == '@' {
				atIndex = i
				break
			}
		}
		if atIndex == -1 || atIndex == len(principal)-1 {
			return fmt.Errorf("%w: cannot extract realm from principal, expected format: user@REALM", ErrInvalidAuthConfig)
		}
		realm = principal[atIndex+1:]
	}

	// 从 principal 中提取 username（去掉 @REALM 部分）
	// sarama/gokrb5 要求 Username 和 Realm 分开传
	atIndex := -1
	for i := len(principal) - 1; i >= 0; i-- {
		if principal[i] == '@' {
			atIndex = i
			break
		}
	}
	username := principal
	if atIndex > 0 {
		username = principal[:atIndex]
	}

	// 获取 krb5.conf 路径
	krb5ConfPath, _ := authConfig["krb5_conf_path"].(string)
	if krb5ConfPath == "" {
		return fmt.Errorf("%w: missing krb5_conf_path", ErrInvalidAuthConfig)
	}

	// 获取 keytab 路径
	keytabPath, _ := authConfig["keytab_path"].(string)
	if keytabPath == "" {
		return fmt.Errorf("%w: missing keytab_path", ErrInvalidAuthConfig)
	}

	serviceName := "kafka"
	if sn, ok := authConfig["service_name"].(string); ok && sn != "" {
		serviceName = sn
	}

	config.Net.SASL.Enable = true
	config.Net.SASL.Mechanism = sarama.SASLTypeGSSAPI
	config.Net.SASL.GSSAPI.ServiceName = serviceName
	config.Net.SASL.GSSAPI.KerberosConfigPath = krb5ConfPath
	config.Net.SASL.GSSAPI.Realm = realm
	config.Net.SASL.GSSAPI.Username = username // 只传用户名部分，不含 @REALM
	config.Net.SASL.GSSAPI.AuthType = sarama.KRB5_KEYTAB_AUTH
	config.Net.SASL.GSSAPI.KeyTabPath = keytabPath

	return nil
}

// SCRAM 客户端实现
// Sarama 需要自定义 SCRAM 客户端来支持 SCRAM-SHA-256 和 SCRAM-SHA-512

// XDGSCRAMClient SCRAM 客户端实现
type XDGSCRAMClient struct {
	*scram.Client
	*scram.ClientConversation
	scram.HashGeneratorFcn
}

// Begin 开始 SCRAM 认证
func (x *XDGSCRAMClient) Begin(userName, password, authzID string) (err error) {
	x.Client, err = x.HashGeneratorFcn.NewClient(userName, password, authzID)
	if err != nil {
		return err
	}
	x.ClientConversation = x.Client.NewConversation()
	return nil
}

// Step 执行 SCRAM 认证步骤
func (x *XDGSCRAMClient) Step(challenge string) (response string, err error) {
	return x.ClientConversation.Step(challenge)
}

// Done 完成 SCRAM 认证
func (x *XDGSCRAMClient) Done() bool {
	return x.ClientConversation.Done()
}

// GetMessageTimestamp 获取指定 Topic 分区 offset 处消息的时间戳
// 通过 Fetch 请求获取消息，返回消息的时间戳
func (c *AdminClient) GetMessageTimestamp(topic string, partition int32, offset int64) (int64, error) {
	// 获取分区 Leader
	leader, err := c.client.Leader(topic, partition)
	if err != nil {
		return 0, fmt.Errorf("failed to get leader: %w", err)
	}

	// 构建 Fetch 请求
	fetchRequest := &sarama.FetchRequest{
		MinBytes:    1,
		MaxWaitTime: 1000, // 1 second
		MaxBytes:    1024, // 只需要一条消息
		Version:     4,
	}

	// AddBlock(topic, partitionID, fetchOffset, maxBytes, leaderEpoch)
	fetchRequest.AddBlock(topic, partition, offset, 1024, -1)

	// 发送 Fetch 请求
	response, err := leader.Fetch(fetchRequest)
	if err != nil {
		return 0, fmt.Errorf("failed to fetch message: %w", err)
	}

	// 解析响应
	block := response.GetBlock(topic, partition)
	if block == nil {
		return 0, fmt.Errorf("no block in fetch response")
	}

	if block.Err != sarama.ErrNoError {
		return 0, fmt.Errorf("fetch error: %s", block.Err)
	}

	// 遍历 RecordsSet 获取时间戳
	for _, records := range block.RecordsSet {
		if records == nil {
			continue
		}

		// 新版本格式 (RecordBatch)
		if records.RecordBatch != nil && len(records.RecordBatch.Records) > 0 {
			batch := records.RecordBatch
			// 第一条消息的时间戳
			if len(batch.Records) > 0 {
				// 计算实际时间戳 = FirstTimestamp + TimestampDelta
				timestamp := batch.FirstTimestamp.Add(batch.Records[0].TimestampDelta)
				return timestamp.Unix(), nil
			}
		}

		// 旧版本格式 (MessageSet)
		if records.MsgSet != nil {
			for _, msgBlock := range records.MsgSet.Messages {
				if msgBlock.Msg != nil {
					return msgBlock.Msg.Timestamp.Unix(), nil
				}
			}
		}
	}

	// 尝试使用 deprecated Records 字段
	if block.Records != nil {
		if block.Records.RecordBatch != nil && len(block.Records.RecordBatch.Records) > 0 {
			batch := block.Records.RecordBatch
			timestamp := batch.FirstTimestamp.Add(batch.Records[0].TimestampDelta)
			return timestamp.Unix(), nil
		}

		if block.Records.MsgSet != nil {
			for _, msgBlock := range block.Records.MsgSet.Messages {
				if msgBlock.Msg != nil {
					return msgBlock.Msg.Timestamp.Unix(), nil
				}
			}
		}
	}

	return 0, fmt.Errorf("no messages found at offset %d", offset)
}

// CalculateConsumerGroupLagSeconds 计算消费者组的 Lag 时间（秒）
// lag_seconds = 当前时间 - 最后消费消息的时间戳
func (c *AdminClient) CalculateConsumerGroupLagSeconds(topic string, partition int32, currentOffset, endOffset int64) (int64, error) {
	// 如果没有 lag，返回 0
	if currentOffset >= endOffset || currentOffset < 0 {
		return 0, nil
	}

	// 获取当前 offset 的消息时间戳
	timestamp, err := c.GetMessageTimestamp(topic, partition, currentOffset)
	if err != nil {
		// 如果无法获取时间戳，返回 -1 表示无法计算
		return -1, err
	}

	// 计算 lag_seconds
	lagSeconds := time.Now().Unix() - timestamp
	if lagSeconds < 0 {
		lagSeconds = 0
	}

	return lagSeconds, nil
}

// MessageHeader 消息头
type MessageHeader struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// MessageRecord 消息记录
type MessageRecord struct {
	Partition int32           `json:"partition"`
	Offset    int64           `json:"offset"`
	Timestamp int64           `json:"timestamp"` // unix milliseconds
	Key       string          `json:"key"`
	Value     []byte          `json:"value"`
	Headers   []MessageHeader `json:"headers"`
}

// GetPartitionOffsets 获取指定分区的起始（最旧）和结束（最新）offset
func (c *AdminClient) GetPartitionOffsets(topic string, partition int32) (start, end int64, err error) {
	start, err = c.client.GetOffset(topic, partition, sarama.OffsetOldest)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get oldest offset: %w", err)
	}
	end, err = c.client.GetOffset(topic, partition, sarama.OffsetNewest)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to get newest offset: %w", err)
	}
	return start, end, nil
}

// OffsetForTime 根据时间戳（毫秒）查找分区上第一个 timestamp >= ts 的 offset
func (c *AdminClient) OffsetForTime(topic string, partition int32, tsMilli int64) (int64, error) {
	offset, err := c.client.GetOffset(topic, partition, tsMilli)
	if err != nil {
		return 0, fmt.Errorf("failed to get offset for time: %w", err)
	}
	return offset, nil
}

// FetchMessages 从指定分区的 startOffset 开始拉取最多 maxCount 条消息。
// 只读：使用 FetchRequest，不创建消费者组、不提交 offset。
// 遇到分区末尾或空批次时停止。
// 注意：一轮 fetch 响应可能包含多个 RecordBatch/MessageSet，
// 每条 append 前必须检查容量，否则会超出 maxCount。
func (c *AdminClient) FetchMessages(topic string, partition int32, startOffset, maxCount int64) ([]MessageRecord, error) {
	leader, err := c.client.Leader(topic, partition)
	if err != nil {
		return nil, fmt.Errorf("failed to get leader: %w", err)
	}

	var records []MessageRecord
	currentOffset := startOffset

	for int64(len(records)) < maxCount {
		fetchRequest := &sarama.FetchRequest{
			MinBytes:    1,
			MaxWaitTime: 1000, // 1s
			MaxBytes:    1024 * 1024,
			Version:     4,
		}
		fetchRequest.AddBlock(topic, partition, currentOffset, 1024*1024, -1)

		response, err := leader.Fetch(fetchRequest)
		if err != nil {
			return records, fmt.Errorf("failed to fetch: %w", err)
		}

		block := response.GetBlock(topic, partition)
		if block == nil {
			break
		}
		if block.Err != sarama.ErrNoError {
			// offset 越界视为结束
			if block.Err == sarama.ErrOffsetOutOfRange {
				break
			}
			return records, fmt.Errorf("fetch error: %s", block.Err)
		}

		// 本轮是否拉到了消息
		fetchedThisRound := false
		lastOffset := currentOffset

		full := false
		for _, recs := range block.RecordsSet {
			if recs == nil {
				continue
			}
			var added bool
			records, added, lastOffset = appendRecordsFromSet(recs, records, partition, maxCount, lastOffset)
			if added {
				fetchedThisRound = true
			}
			if int64(len(records)) >= maxCount {
				full = true
				break
			}
		}

		// 兼容 deprecated Records 字段
		if !fetchedThisRound && !full && block.Records != nil {
			var added bool
			records, added, lastOffset = appendRecordsFromSet(block.Records, records, partition, maxCount, lastOffset)
			if added {
				fetchedThisRound = true
			}
		}

		// 没拉到消息：到达分区末尾或空批次，停止
		if !fetchedThisRound {
			break
		}

		// 已拿满，停止
		if full {
			break
		}

		// 推进 offset；若未推进（防死循环）
		if lastOffset+1 <= currentOffset {
			break
		}
		currentOffset = lastOffset + 1
	}

	return records, nil
}

// appendRecordsFromSet 从单个 Records（RecordBatch 或 MessageSet）解析记录并追加到 out，
// 每条 append 前检查容量（maxCount），确保最终不超过 maxCount。
// 返回追加后的切片、是否追加了记录、以及见到的最大 offset。
func appendRecordsFromSet(recs *sarama.Records, out []MessageRecord, partition int32, maxCount int64, lastOffset int64) ([]MessageRecord, bool, int64) {
	added := false

	// 新版本格式 (RecordBatch)
	if recs.RecordBatch != nil {
		batch := recs.RecordBatch
		for _, r := range batch.Records {
			if r == nil {
				continue
			}
			if int64(len(out)) >= maxCount {
				return out, added, lastOffset
			}
			recOffset := batch.FirstOffset + r.OffsetDelta
			ts := batch.FirstTimestamp.Add(r.TimestampDelta)
			out = append(out, MessageRecord{
				Partition: partition,
				Offset:    recOffset,
				Timestamp: ts.UnixMilli(),
				Key:       string(r.Key),
				Value:     append([]byte(nil), r.Value...),
				Headers:   convertHeaders(r.Headers),
			})
			if recOffset > lastOffset {
				lastOffset = recOffset
			}
			added = true
		}
	}

	// 旧版本格式 (MessageSet)
	if recs.MsgSet != nil {
		for _, msgBlock := range recs.MsgSet.Messages {
			if msgBlock == nil || msgBlock.Msg == nil {
				continue
			}
			if int64(len(out)) >= maxCount {
				return out, added, lastOffset
			}
			out = append(out, MessageRecord{
				Partition: partition,
				Offset:    msgBlock.Offset,
				Timestamp: msgBlock.Msg.Timestamp.UnixMilli(),
				Key:       string(msgBlock.Msg.Key),
				Value:     append([]byte(nil), msgBlock.Msg.Value...),
			})
			if msgBlock.Offset > lastOffset {
				lastOffset = msgBlock.Offset
			}
			added = true
		}
	}

	return out, added, lastOffset
}

// convertHeaders 将 sarama RecordHeader 转为 MessageHeader
func convertHeaders(headers []*sarama.RecordHeader) []MessageHeader {
	if len(headers) == 0 {
		return nil
	}
	result := make([]MessageHeader, 0, len(headers))
	for _, h := range headers {
		if h == nil {
			continue
		}
		result = append(result, MessageHeader{
			Key:   string(h.Key),
			Value: string(h.Value),
		})
	}
	return result
}
