package collector

import (
	"context"
	"fmt"
	"sync"
	"time"

	"kafka-management-platform/internal/config"
	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
	"kafka-management-platform/internal/service/monitor"
	"kafka-management-platform/pkg/encryption"
	"kafka-management-platform/pkg/kafka"
	"kafka-management-platform/pkg/victoriametrics"
)

// Collector 数据采集器（独立进程）
// 负责从 Kafka 集群采集指标并写入 VictoriaMetrics，支持多集群并行采集
type Collector struct {
	cfg               *config.Config
	clusterRepo       repository.ClusterRepository
	consumerGroupRepo repository.ConsumerGroupRepository
	encryptSvc        *encryption.Service
	monitorSvc        *monitor.Service
	vmClient          *victoriametrics.Client
	adminPool         sync.Map // map[int64]*kafka.AdminClient
	kerberosBaseDir   string
	concurrency       int
	semaphore         chan struct{}
	syncInterval      time.Duration
	stopCh            chan struct{}
	wg                sync.WaitGroup
}

// NewCollector 创建 Collector
func NewCollector(cfg *config.Config, clusterRepo repository.ClusterRepository, consumerGroupRepo repository.ConsumerGroupRepository) *Collector {
	var encryptSvc *encryption.Service
	if cfg.Encryption.Key != "" {
		var err error
		encryptSvc, err = encryption.NewService(cfg.Encryption.Key)
		if err != nil {
			logger.Warn("Failed to create encryption service, auth config will not be decrypted", "error", err)
			encryptSvc = nil
		}
	}

	vmClient := victoriametrics.NewClient(
		cfg.VictoriaMetrics.WriteURL,
		cfg.VictoriaMetrics.QueryURL,
		cfg.VictoriaMetrics.Enabled,
	)

	kerberosBaseDir := "./kerberos"
	monitorSvc := monitor.NewService(clusterRepo, encryptSvc, vmClient, kerberosBaseDir)

	concurrency := cfg.Collector.Concurrency
	if concurrency <= 0 {
		concurrency = 10
	}

	interval := 30
	if cfg.Collector.Interval > 0 {
		interval = cfg.Collector.Interval
	}
	syncInterval := time.Duration(interval) * time.Second

	logger.Info("Collector config", "concurrency", concurrency, "interval", syncInterval)

	return &Collector{
		cfg:               cfg,
		clusterRepo:       clusterRepo,
		consumerGroupRepo: consumerGroupRepo,
		encryptSvc:        encryptSvc,
		monitorSvc:        monitorSvc,
		vmClient:          vmClient,
		kerberosBaseDir:   kerberosBaseDir,
		concurrency:       concurrency,
		semaphore:         make(chan struct{}, concurrency),
		syncInterval:      syncInterval,
		stopCh:            make(chan struct{}),
	}
}

// Start 启动 Collector
func (c *Collector) Start() error {
	logger.Info("Starting collector...")
	c.wg.Add(1)
	go c.runLoop()
	logger.Info("Collector started")
	return nil
}

// Stop 停止 Collector
func (c *Collector) Stop() error {
	logger.Info("Stopping collector...")

	// 关闭所有 Admin Client
	c.adminPool.Range(func(key, value interface{}) bool {
		if client, ok := value.(*kafka.AdminClient); ok {
			client.Close()
		}
		c.adminPool.Delete(key)
		return true
	})

	close(c.stopCh)
	c.wg.Wait()
	logger.Info("Collector stopped")
	return nil
}

// runLoop 运行定时采集循环
func (c *Collector) runLoop() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.syncInterval)
	defer ticker.Stop()

	// 立即执行一次
	c.collectAll()

	for {
		select {
		case <-ticker.C:
			c.collectAll()
		case <-c.stopCh:
			return
		}
	}
}

// collectAll 并发采集所有集群
func (c *Collector) collectAll() {
	if !c.vmClient.IsEnabled() {
		logger.Warn("VictoriaMetrics is disabled, skipping collection")
		return
	}

	ctx := context.Background()
	clusters, _, err := c.clusterRepo.List(ctx, 0, 1000)
	if err != nil {
		logger.Error("Failed to list clusters", "error", err)
		return
	}

	if len(clusters) == 0 {
		logger.Warn("No clusters to collect")
		return
	}

	startTime := time.Now()
	logger.Info("Starting collection", "clusters", len(clusters), "concurrency", c.concurrency)

	var (
		mu           sync.Mutex
		success      int32
		fail         int32
		totalMetrics int
	)

	var wg sync.WaitGroup
	for _, cluster := range clusters {
		c.semaphore <- struct{}{} // 占位，满了就阻塞等待
		wg.Add(1)
		go func(cl *models.Cluster) {
			defer wg.Done()
			defer func() { <-c.semaphore }()

			metricCount, err := c.collectCluster(ctx, cl)
			if err != nil {
				logger.Error("Failed to collect cluster", "cluster_id", cl.ClusterID, "cluster_name", cl.ClusterName, "error", err)
				mu.Lock()
				fail++
				mu.Unlock()
				return
			}
			mu.Lock()
			success++
			totalMetrics += metricCount
			mu.Unlock()
		}(cluster)
	}
	wg.Wait()

	elapsed := time.Since(startTime)
	logger.Info("Collection completed", "success", success, "total", len(clusters), "metrics", totalMetrics, "elapsed", elapsed)
}

// collectCluster 采集单个集群的指标（AdminClient + JMX 并行，合并写入 VM）
func (c *Collector) collectCluster(ctx context.Context, cluster *models.Cluster) (int, error) {
	// 1. 先获取集群元数据（包含 broker 列表），用于 JMX broker_id 匹配
	metrics, err := c.monitorSvc.GetClusterMetrics(ctx, cluster.ClusterID)
	if err != nil {
		logger.Warn("Failed to get cluster metrics for broker list", "cluster_id", cluster.ClusterID, "error", err)
		metrics = nil
	}

	// 构建 host → broker_id 映射（用于 JMX 指标匹配实际 Kafka broker ID）
	brokerHostMap := make(map[string]int)
	if metrics != nil {
		for _, b := range metrics.Brokers {
			brokerHostMap[b.Host] = int(b.ID)
		}
	}

	// 2. 预获取共享数据：分区详情（Admin 和 JMX 都需要，只请求一次）
	partitionDetails, err := c.monitorSvc.GetTopicPartitionDetails(ctx, cluster.ClusterID)
	if err != nil {
		logger.Warn("Failed to get partition details", "cluster_id", cluster.ClusterID, "error", err)
		partitionDetails = nil
	}

	// 3. 并行采集 AdminClient 指标 + JMX 指标 + 消费组活动
	var (
		adminMetrics      []victoriametrics.Metric
		jmxMetrics        []victoriametrics.Metric
		activityMetrics   []victoriametrics.Metric
		adminHealthy      bool
		activityCollected bool
	)
	var wg sync.WaitGroup

	wg.Add(3)
	go func() {
		defer wg.Done()
		adminMetrics, adminHealthy = c.collectAdminMetrics(ctx, cluster, partitionDetails)
	}()
	go func() {
		defer wg.Done()
		jmxMetrics = c.collectJMXMetrics(ctx, cluster, brokerHostMap)
	}()
	go func() {
		defer wg.Done()
		// 消费组活动（状态机/提交时间/重平衡事件）写入数据库，
		// 供消费组管理页展示（提交时间/最后活跃/重平衡风暴）
		if metrics == nil || len(metrics.ConsumerGroups) == 0 {
			return
		}
		if m, err := c.collectConsumerGroupActivity(ctx, cluster, metrics.ConsumerGroups); err != nil {
			logger.Warn("Failed to collect consumer group activity", "cluster_id", cluster.ClusterID, "error", err)
		} else {
			activityMetrics = m
			activityCollected = true
		}
	}()
	wg.Wait()

	_ = activityCollected // 预留：未采集成功时活动表保留上一轮数据

	// 如果 AdminClient 不健康，记录警告（仍写入 VM，方便监控异常）
	if !adminHealthy {
		logger.Warn("AdminClient unhealthy, metrics may be zero values",
			"cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName)
	}

	// 合并写入 VM（一次 HTTP 请求）
	all := append(adminMetrics, jmxMetrics...)
	all = append(all, activityMetrics...)
	if len(all) == 0 {
		return 0, nil
	}

	if err := c.vmClient.Write(ctx, all); err != nil {
		return 0, fmt.Errorf("failed to write metrics to VM: %w", err)
	}

	return len(all), nil
}
