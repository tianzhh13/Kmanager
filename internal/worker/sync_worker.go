package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"syscall"
	"time"

	"kafka-management-platform/internal/config"
	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
	"kafka-management-platform/internal/service/acl"
	"kafka-management-platform/pkg/encryption"
	"kafka-management-platform/pkg/kafka"

	"github.com/IBM/sarama"
)

const (
	// 最大重试次数
	maxRetries = 3
	// 重试间隔
	retryInterval = 10 * time.Second
	// 集群同步最大并发数
	maxSyncConcurrency = 10
	// 池化 Admin Client 的最大复用次数：超过后主动重建。
	// 复用连接的同步链路易受"对端静默回收"影响（LB/防火墙或 broker
	// connections.max.idle.ms 超时断开，本端无感知，下次写才报 broken pipe/EOF）；
	// 定期重建可保证不会长期命中旧连接。
	adminClientMaxReuse = 100
)

// pooledAdminClient 池化的 Admin Client，附带复用计数用于周期性轮换
type pooledAdminClient struct {
	client *kafka.AdminClient
	uses   int
}

// SyncWorker 数据同步 Worker
// 负责 Topic/ACL 元数据同步和审计日志清理，指标采集已迁移至独立 Collector 进程
type SyncWorker struct {
	cfg             *config.Config
	clusterRepo     repository.ClusterRepository
	topicRepo       repository.TopicRepository
	aclRepo         repository.ACLRepository
	auditLogRepo    repository.AuditLogRepository
	encryptSvc      *encryption.Service
	adminPool       sync.Map // map[int64]*pooledAdminClient
	kerberosBaseDir string
	syncInterval    time.Duration // 同步间隔
	stopCh          chan struct{}
	wg              sync.WaitGroup
}

// NewSyncWorker 创建数据同步 Worker
func NewSyncWorker(
	cfg *config.Config,
	clusterRepo repository.ClusterRepository,
	topicRepo repository.TopicRepository,
	aclRepo repository.ACLRepository,
	auditLogRepo repository.AuditLogRepository,
) *SyncWorker {
	var encryptSvc *encryption.Service
	if cfg.Encryption.Key != "" {
		var err error
		encryptSvc, err = encryption.NewService(cfg.Encryption.Key)
		if err != nil {
			logger.Warn("Failed to create encryption service, auth config will not be decrypted", "error", err)
			encryptSvc = nil
		}
	}

	// base dir 来自统一配置源 kerberos.base_dir（Task 15.2）
	kerberosBaseDir := cfg.Kerberos.BaseDir
	if kerberosBaseDir == "" {
		kerberosBaseDir = "./kerberos"
	}

	// 从配置读取同步间隔，默认 30 秒
	syncInterval := 30 * time.Second
	if cfg.SyncWorker.Interval > 0 {
		syncInterval = time.Duration(cfg.SyncWorker.Interval) * time.Second
	}
	logger.Info("Sync worker interval", "interval", syncInterval)

	return &SyncWorker{
		cfg:             cfg,
		clusterRepo:     clusterRepo,
		topicRepo:       topicRepo,
		aclRepo:         aclRepo,
		auditLogRepo:    auditLogRepo,
		encryptSvc:      encryptSvc,
		kerberosBaseDir: kerberosBaseDir,
		syncInterval:    syncInterval,
		stopCh:          make(chan struct{}),
	}
}

// Start 启动 Worker
func (w *SyncWorker) Start() error {
	logger.Info("Starting sync worker...")

	// 启动定时同步任务
	w.wg.Add(1)
	go w.runScheduledSync()

	// 启动日志清理任务
	w.wg.Add(1)
	go w.runLogCleanup()

	logger.Info("Sync worker started")
	return nil
}

// Stop 停止 Worker
func (w *SyncWorker) Stop() error {
	logger.Info("Stopping sync worker...")

	// 关闭所有 Admin Client
	w.adminPool.Range(func(key, value interface{}) bool {
		if pooled, ok := value.(*pooledAdminClient); ok {
			pooled.client.Close()
		}
		w.adminPool.Delete(key)
		return true
	})

	close(w.stopCh)
	w.wg.Wait()
	logger.Info("Sync worker stopped")
	return nil
}

// runScheduledSync 运行定时同步
func (w *SyncWorker) runScheduledSync() {
	defer w.wg.Done()

	// 使用配置的同步间隔
	ticker := time.NewTicker(w.syncInterval)
	defer ticker.Stop()

	// 立即执行一次同步
	w.syncAllClustersWithRetry()

	for {
		select {
		case <-ticker.C:
			w.syncAllClustersWithRetry()
		case <-w.stopCh:
			return
		}
	}
}

// syncAllClustersWithRetry 带重试的同步所有集群（并发控制）
func (w *SyncWorker) syncAllClustersWithRetry() {
	ctx := context.Background()

	clusters, _, err := w.clusterRepo.List(ctx, 0, 1000)
	if err != nil {
		logger.Error("Failed to list clusters", "error", err)
		return
	}

	logger.Info("Found clusters to sync", "count", len(clusters))

	// 使用 channel 作为信号量控制并发数
	sem := make(chan struct{}, maxSyncConcurrency)
	var wg sync.WaitGroup

	for _, cluster := range clusters {
		clusterID := cluster.ClusterID
		wg.Add(1)
		sem <- struct{}{} // 获取并发槽位
		go func() {
			defer wg.Done()
			defer func() { <-sem }() // 释放并发槽位
			w.syncClusterWithRetry(ctx, clusterID)
		}()
	}

	wg.Wait()
}

// syncClusterWithRetry 带重试的同步单个集群
func (w *SyncWorker) syncClusterWithRetry(ctx context.Context, clusterID int64) {
	var lastErr error
	for i := 0; i < maxRetries; i++ {
		// 每次重试都有独立的超时控制（防止 Kafka 集群无响应时永久阻塞）
		syncCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		err := w.SyncCluster(syncCtx, clusterID)
		cancel()
		if err == nil {
			return
		}
		lastErr = err

		isLast := i == maxRetries-1
		if isLast {
			break
		}

		if isTransientNetworkError(err) {
			// 半开连接/连接被对端回收属于可预期抖动：连接已从池中移除，
			// 立即用新连接重试即可，不必等固定退避
			logger.Warn("Transient kafka connection error, retrying immediately",
				"attempt", i+1, "max_retries", maxRetries, "cluster_id", clusterID, "error", err)
			continue
		}

		logger.Warn("Failed to sync cluster, retrying", "attempt", i+1, "max_retries", maxRetries, "cluster_id", clusterID, "error", err)
		select {
		case <-time.After(retryInterval):
		case <-w.stopCh:
			return
		}
	}
	logger.Error("Failed to sync cluster after retries", "cluster_id", clusterID, "max_retries", maxRetries, "error", lastErr)
}

// isTransientNetworkError 判断是否为连接级偶发抖动（对端静默回收连接、半开连接等）。
// 这类错误重建连接后通常立即恢复，不需要退避也不需要按故障告警。
func isTransientNetworkError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := err.Error()
	for _, keyword := range []string{
		"EOF",
		"broken pipe",
		"connection reset by peer",
		"use of closed network connection",
	} {
		if strings.Contains(msg, keyword) {
			return true
		}
	}
	return false
}

// runLogCleanup 运行日志清理
func (w *SyncWorker) runLogCleanup() {
	defer w.wg.Done()

	// 每天凌晨 3 点执行一次
	ticker := time.NewTicker(24 * time.Hour)
	defer ticker.Stop()

	// 等待到下一个凌晨 3 点
	now := time.Now()
	nextRun := time.Date(now.Year(), now.Month(), now.Day(), 3, 0, 0, 0, now.Location())
	if nextRun.Before(now) {
		nextRun = nextRun.Add(24 * time.Hour)
	}
	duration := nextRun.Sub(now)

	select {
	case <-time.After(duration):
		// 执行一次清理
	case <-w.stopCh:
		return
	}

	// 持续定时清理
	ticker.Stop()
	ticker = time.NewTicker(24 * time.Hour)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			w.cleanupLogs()
		case <-w.stopCh:
			return
		}
	}
}

// SyncCluster 同步单个集群
func (w *SyncWorker) SyncCluster(ctx context.Context, clusterID int64) error {
	logger.Info("Syncing cluster", "cluster_id", clusterID)

	// 获取集群配置
	cluster, err := w.clusterRepo.FindByID(ctx, clusterID)
	if err != nil {
		return fmt.Errorf("failed to get cluster: %w", err)
	}

	// 获取或创建 Admin Client
	adminClient, err := w.getAdminClient(cluster)
	if err != nil {
		return fmt.Errorf("failed to get admin client: %w", err)
	}

	// 保活所有 broker 连接：同步请求每轮只触到少数 broker，其余连接容易被
	// broker 按 connections.max.idle.ms 回收，导致下次使用时 EOF/broken pipe
	adminClient.KeepAliveBrokers()

	// 同步 Topics
	if err := w.syncTopics(ctx, adminClient, clusterID); err != nil {
		if !isTransientNetworkError(err) {
			logger.Error("Failed to sync topics", "cluster_id", clusterID, "error", err)
		}
		// 连接可能已损坏，从池中移除，触发下次重试时重建连接
		w.RemoveAdminClient(clusterID)
		return fmt.Errorf("failed to sync topics: %w", err)
	}
	// 同步 ACLs
	if err := w.syncACLs(ctx, adminClient, clusterID); err != nil {
		if !isTransientNetworkError(err) {
			logger.Error("Failed to sync ACLs", "cluster_id", clusterID, "error", err)
		}
		// 连接可能已损坏，从池中移除，触发下次重试时重建连接
		w.RemoveAdminClient(clusterID)
		return fmt.Errorf("failed to sync ACLs: %w", err)
	}

	logger.Info("Cluster synced successfully", "cluster_id", clusterID)
	return nil
}

// syncTopics 同步 Topics
func (w *SyncWorker) syncTopics(ctx context.Context, adminClient *kafka.AdminClient, clusterID int64) error {
	// 从 Kafka 获取 Topics
	kafkaTopics, err := adminClient.ListTopics()
	if err != nil {
		return fmt.Errorf("failed to list topics from kafka: %w", err)
	}

	// 从数据库获取 Topics
	dbTopics, err := w.topicRepo.ListByCluster(ctx, clusterID)
	if err != nil {
		return fmt.Errorf("failed to list topics from database: %w", err)
	}

	// 构建数据库中 Topic 名称集合
	dbTopicMap := make(map[string]*models.Topic)
	for _, topic := range dbTopics {
		dbTopicMap[topic.TopicName] = topic
	}

	now := time.Now()

	// 处理 Kafka 中的 Topics
	for topicName, kafkaTopic := range kafkaTopics {
		// 检查是否已存在
		if existing, exists := dbTopicMap[topicName]; exists {
			// 更新现有 Topic（如果配置有变更）
			partitions := kafkaTopic.NumPartitions
			replicationFactor := kafkaTopic.ReplicationFactor

			// 只有当配置变更时才更新
			if existing.Partitions != partitions || existing.ReplicationFactor != replicationFactor {
				existing.Partitions = partitions
				existing.ReplicationFactor = replicationFactor
				existing.SyncStatus = models.SyncStatusSynced
				existing.LastSyncAt = &now
				if err := w.topicRepo.Update(ctx, existing); err != nil {
					logger.Error("Failed to update topic", "topic", topicName, "error", err)
				}
			} else {
				if existing.SyncStatus != models.SyncStatusSynced {
					existing.SyncStatus = models.SyncStatusSynced
					existing.LastSyncAt = &now
					if err := w.topicRepo.Update(ctx, existing); err != nil {
						logger.Error("Failed to update topic sync status", "topic", topicName, "error", err)
					}
				}
			}
			delete(dbTopicMap, topicName)
		} else {
			// 创建新 Topic
			topic := &models.Topic{
				ClusterID:         clusterID,
				TopicName:         topicName,
				Partitions:        kafkaTopic.NumPartitions,
				ReplicationFactor: kafkaTopic.ReplicationFactor,
				SyncStatus:        models.SyncStatusSynced,
				LastSyncAt:        &now,
			}
			if err := w.topicRepo.Create(ctx, topic); err != nil {
				logger.Error("Failed to create topic", "topic", topicName, "error", err)
			}
		}
	}

	// 清理数据库中已删除的 Topics
	for _, topic := range dbTopicMap {
		if err := w.topicRepo.Delete(ctx, topic.TopicID); err != nil {
			logger.Error("Failed to delete topic", "topic", topic.TopicName, "error", err)
		}
	}

	return nil
}

// syncACLs 同步 ACLs
func (w *SyncWorker) syncACLs(ctx context.Context, adminClient *kafka.AdminClient, clusterID int64) error {
	// 从 Kafka 获取 ACLs（使用 Any 过滤器获取所有 ACL）
	// 注意：不能使用空的 AclFilter{}，因为零值是 Unknown 类型，某些 Kafka 版本不支持
	kafkaACLs, err := adminClient.ListACLs(sarama.AclFilter{
		ResourceType:              sarama.AclResourceAny,
		ResourcePatternTypeFilter: sarama.AclPatternMatch,
		Operation:                 sarama.AclOperationAny,
		PermissionType:            sarama.AclPermissionAny,
	})
	if err != nil {
		return fmt.Errorf("failed to list acls from kafka: %w", err)
	}

	// 从数据库获取 ACLs
	dbACLs, err := w.aclRepo.ListByCluster(ctx, clusterID)
	if err != nil {
		return fmt.Errorf("failed to list acls from database: %w", err)
	}

	// 构建数据库中 ACL 映射
	dbACLMap := make(map[string]*models.ACL)
	for _, acl := range dbACLs {
		key := buildACLKey(acl)
		dbACLMap[key] = acl
	}

	now := time.Now()

	// 处理 Kafka 中的 ACLs
	for _, resourceACL := range kafkaACLs {
		for _, kafkaACL := range resourceACL.Acls {
			// sarama 枚举是 int 常量，必须经 acl 包转换成平台字符串值
			// （直接 models.ResourceType(x) 会得到 "\x02" 这类 rune 字符串写入数据库）
			acl := &models.ACL{
				ClusterID:       clusterID,
				ResourceType:    acl.ConvertResourceTypeFromSarama(resourceACL.ResourceType),
				ResourceName:    resourceACL.ResourceName,
				ResourcePattern: acl.ConvertPatternTypeFromSarama(resourceACL.ResourcePatternType),
				Principal:       kafkaACL.Principal,
				Host:            kafkaACL.Host,
				Operation:       acl.ConvertOperationFromSarama(kafkaACL.Operation),
				PermissionType:  acl.ConvertPermissionTypeFromSarama(kafkaACL.PermissionType),
			}
			key := buildACLKey(acl)

			if existing, exists := dbACLMap[key]; exists {
				// 更新同步状态
				existing.SyncStatus = models.SyncStatusSynced
				existing.LastSyncAt = &now
				if err := w.aclRepo.Update(ctx, existing); err != nil {
					logger.Error("Failed to update ACL", "error", err)
				}
				delete(dbACLMap, key)
			} else {
				// 创建新 ACL
				acl.SyncStatus = models.SyncStatusSynced
				acl.LastSyncAt = &now
				if err := w.aclRepo.Create(ctx, acl); err != nil {
					logger.Error("Failed to create ACL", "error", err)
				}
			}
		}
	}

	// 清理数据库中已删除的 ACLs
	for _, acl := range dbACLMap {
		if err := w.aclRepo.Delete(ctx, acl.ACLID); err != nil {
			logger.Error("Failed to delete ACL", "acl_id", acl.ACLID, "error", err)
		}
	}

	return nil
}

// buildACLKey 构建 ACL 唯一键（7 字段完整匹配，含 ResourcePattern）。
// Kafka 侧与数据库侧都先归一为 models.ACL 后再构建，保证两侧 key 可比
func buildACLKey(acl *models.ACL) string {
	return fmt.Sprintf("%s:%s:%s:%s:%s:%s:%s", acl.ResourceType, acl.ResourceName, acl.ResourcePattern, acl.Principal, acl.Host, acl.Operation, acl.PermissionType)
}

// cleanupLogs 清理日志
func (w *SyncWorker) cleanupLogs() {
	logger.Info("Running log cleanup...")

	// 默认清理 180 天前的日志
	retentionDays := 180
	cutoffTime := time.Now().AddDate(0, 0, -retentionDays)

	deleted, err := w.auditLogRepo.DeleteBefore(context.Background(), cutoffTime)
	if err != nil {
		logger.Error("Failed to cleanup logs", "error", err)
		return
	}

	logger.Info("Cleaned up audit logs", "deleted", deleted, "retention_days", retentionDays)
}

// StartLogCleanup 手动触发日志清理
func (w *SyncWorker) StartLogCleanup(retentionDays int) (int64, error) {
	if retentionDays <= 0 {
		retentionDays = 180
	}

	cutoffTime := time.Now().AddDate(0, 0, -retentionDays)
	return w.auditLogRepo.DeleteBefore(context.Background(), cutoffTime)
}

// getAdminClient 获取或创建 Admin Client
func (w *SyncWorker) getAdminClient(cluster *models.Cluster) (*kafka.AdminClient, error) {
	// 解密认证配置
	authConfigJSON := cluster.AuthConfig
	if w.encryptSvc != nil && authConfigJSON != "" {
		decrypted, err := w.encryptSvc.Decrypt(authConfigJSON)
		if err != nil {
			logger.Warn("Failed to decrypt auth config", "cluster_id", cluster.ClusterID, "error", err)
		} else {
			authConfigJSON = string(decrypted)
		}
	}

	// 先从池中获取
	if value, exists := w.adminPool.Load(cluster.ClusterID); exists {
		pooled := value.(*pooledAdminClient)
		// 测试连接是否有效
		if err := pooled.client.TestConnection(); err == nil {
			pooled.uses++
			// 复用超过阈值后主动轮换，避免长期复用同一组连接反复命中对端静默回收
			if pooled.uses <= adminClientMaxReuse {
				return pooled.client, nil
			}
			logger.Info("Admin client reached max reuse, rotating", "cluster_id", cluster.ClusterID, "uses", pooled.uses)
		} else {
			logger.Info("Admin client stale, recreating", "cluster_id", cluster.ClusterID)
		}
		// 连接失效或需要轮换，关闭旧连接并从池中移除
		pooled.client.Close()
		w.adminPool.Delete(cluster.ClusterID)
	}

	// 创建新的 Admin Client（支持 Kerberos）
	client, err := kafka.NewAdminClientWithKerberos(cluster, authConfigJSON, w.kerberosBaseDir)
	if err != nil {
		return nil, err
	}

	// 存入池中
	w.adminPool.Store(cluster.ClusterID, &pooledAdminClient{client: client})
	return client, nil
}

// RemoveAdminClient 从连接池中移除 Admin Client
func (w *SyncWorker) RemoveAdminClient(clusterID int64) {
	if value, exists := w.adminPool.LoadAndDelete(clusterID); exists {
		if pooled, ok := value.(*pooledAdminClient); ok {
			pooled.client.Close()
		}
	}
}

// ManualSync 手动触发同步
func (w *SyncWorker) ManualSync(clusterID int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	return w.SyncCluster(ctx, clusterID)
}

// TriggerSync 触发指定集群的同步（带重试）
func (w *SyncWorker) TriggerSync(ctx context.Context, clusterID int64) {
	w.syncClusterWithRetry(ctx, clusterID)
}
