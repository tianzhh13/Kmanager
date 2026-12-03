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
	adminTimeout      time.Duration
	jmxTimeout        time.Duration
	writeTimeout      time.Duration
	syncInterval      time.Duration
	ctx               context.Context
	cancel            context.CancelFunc
	jobsReady         chan struct{}
	jobsMu            sync.Mutex
	jobs              []*models.Cluster
	scheduledClusters map[int64]struct{}
	lifecycleMu       sync.Mutex
	startOnce         sync.Once
	stopOnce          sync.Once
	wg                sync.WaitGroup
}

type jmxCollectionResult struct {
	metrics   []victoriametrics.Metric
	available bool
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

	adminTimeout := time.Duration(cfg.Collector.AdminTimeout) * time.Second
	if adminTimeout <= 0 {
		adminTimeout = 30 * time.Second
	}
	jmxTimeout := time.Duration(cfg.Collector.JMXTimeout) * time.Second
	if jmxTimeout <= 0 {
		jmxTimeout = 15 * time.Second
	}
	writeTimeout := time.Duration(cfg.Collector.WriteTimeout) * time.Second
	if writeTimeout <= 0 {
		writeTimeout = 15 * time.Second
	}

	ctx, cancel := context.WithCancel(context.Background())
	logger.Info("Collector config", "component", "collector", "concurrency", concurrency, "interval", syncInterval, "admin_timeout", adminTimeout, "jmx_timeout", jmxTimeout, "write_timeout", writeTimeout, "vm_enabled", cfg.VictoriaMetrics.Enabled)

	return &Collector{
		cfg:               cfg,
		clusterRepo:       clusterRepo,
		consumerGroupRepo: consumerGroupRepo,
		encryptSvc:        encryptSvc,
		monitorSvc:        monitorSvc,
		vmClient:          vmClient,
		kerberosBaseDir:   kerberosBaseDir,
		concurrency:       concurrency,
		adminTimeout:      adminTimeout,
		jmxTimeout:        jmxTimeout,
		writeTimeout:      writeTimeout,
		syncInterval:      syncInterval,
		ctx:               ctx,
		cancel:            cancel,
		jobsReady:         make(chan struct{}, concurrency),
		scheduledClusters: make(map[int64]struct{}),
	}
}

// Start 启动 Collector
func (c *Collector) Start() error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()

	if c.ctx.Err() != nil {
		return fmt.Errorf("collector has already been stopped")
	}

	started := false
	c.startOnce.Do(func() {
		started = true
		logger.Info("Starting collector...", "component", "collector", "interval", c.syncInterval, "vm_enabled", c.vmClient.IsEnabled())
		c.wg.Add(1 + c.concurrency)
		go c.runLoop()
		for i := 0; i < c.concurrency; i++ {
			go c.runWorker()
		}
	})
	if !started {
		return fmt.Errorf("collector already started")
	}
	logger.Info("Collector started")
	return nil
}

// Stop 停止 Collector
func (c *Collector) Stop() error {
	c.lifecycleMu.Lock()
	c.stopOnce.Do(func() {
		logger.Info("Stopping collector...")
		c.cancel()

		// 关闭所有 Admin Client
		c.adminPool.Range(func(key, value interface{}) bool {
			if client, ok := value.(*kafka.AdminClient); ok {
				client.Close()
			}
			c.adminPool.Delete(key)
			return true
		})
	})
	c.lifecycleMu.Unlock()
	c.wg.Wait()
	logger.Info("Collector stopped")
	return nil
}

// runLoop 定期刷新集群列表并将集群任务放入有界 worker 池。
// 调度器不会等待采集任务结束；任务队列和单集群 single-flight 避免重复堆积。
func (c *Collector) runLoop() {
	defer c.wg.Done()

	ticker := time.NewTicker(c.syncInterval)
	defer ticker.Stop()

	c.collectAll(c.ctx)
	for {
		select {
		case <-ticker.C:
			c.collectAll(c.ctx)
		case <-c.ctx.Done():
			return
		}
	}
}

func (c *Collector) runWorker() {
	defer c.wg.Done()

	for {
		select {
		case <-c.ctx.Done():
			return
		case <-c.jobsReady:
		}
		if c.ctx.Err() != nil {
			return
		}
		cluster := c.dequeueCluster()
		if cluster == nil {
			continue
		}

		start := time.Now()
		metricCount, err := c.collectCluster(c.ctx, cluster)
		if err != nil {
			logger.Error("Failed to collect cluster", "component", "collector", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName, "elapsed", time.Since(start), "error", err)
		} else {
			logger.Info("Cluster collection completed", "component", "collector", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName, "metrics", metricCount, "elapsed", time.Since(start))
		}

		c.jobsMu.Lock()
		delete(c.scheduledClusters, cluster.ClusterID)
		moreJobs := len(c.jobs) > 0
		c.jobsMu.Unlock()
		if moreJobs {
			select {
			case c.jobsReady <- struct{}{}:
			default:
			}
		}
	}
}

func (c *Collector) enqueueCluster(cluster *models.Cluster) bool {
	c.jobsMu.Lock()
	defer c.jobsMu.Unlock()

	if c.ctx.Err() != nil {
		return false
	}
	if _, exists := c.scheduledClusters[cluster.ClusterID]; exists {
		return false
	}
	c.scheduledClusters[cluster.ClusterID] = struct{}{}
	c.jobs = append(c.jobs, cluster)
	return true
}

func (c *Collector) dequeueCluster() *models.Cluster {
	c.jobsMu.Lock()
	defer c.jobsMu.Unlock()

	if len(c.jobs) == 0 {
		return nil
	}
	cluster := c.jobs[0]
	c.jobs[0] = nil
	c.jobs = c.jobs[1:]
	if len(c.jobs) == 0 {
		c.jobs = nil
	}
	return cluster
}

// collectAll 刷新集群列表并调度采集任务，不等待本轮任务结束。
func (c *Collector) collectAll(parent context.Context) {
	if !c.vmClient.IsEnabled() {
		logger.Warn("VictoriaMetrics is disabled, skipping collection", "component", "collector")
		return
	}

	startTime := time.Now()
	listCtx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	clusters, err := listAllClusters(listCtx, c.clusterRepo)
	if err != nil {
		logger.Error("Failed to list clusters", "component", "collector", "elapsed", time.Since(startTime), "error", err)
		return
	}
	if len(clusters) == 0 {
		logger.Warn("No clusters to collect", "component", "collector")
		return
	}

	queued := 0
	for _, cluster := range clusters {
		if c.enqueueCluster(cluster) {
			queued++
		}
	}
	for i := 0; i < queued && i < c.concurrency; i++ {
		select {
		case c.jobsReady <- struct{}{}:
		default:
		}
	}

	logger.Info("Collection scheduled", "component", "collector", "clusters", len(clusters), "queued", queued, "already_scheduled", len(clusters)-queued, "concurrency", c.concurrency, "elapsed", time.Since(startTime))
}

const clusterListPageSize = 1000

func listAllClusters(ctx context.Context, clusterRepo repository.ClusterRepository) ([]*models.Cluster, error) {
	var clusters []*models.Cluster
	for offset := 0; ; {
		page, _, err := clusterRepo.List(ctx, offset, clusterListPageSize)
		if err != nil {
			return nil, fmt.Errorf("list clusters at offset %d: %w", offset, err)
		}
		if len(page) == 0 {
			return clusters, nil
		}
		clusters = append(clusters, page...)
		offset += len(page)
		if len(page) < clusterListPageSize {
			return clusters, nil
		}
	}
}

// collectCluster 采集单个集群的指标，各数据源使用独立 deadline 并合并写入 VM。
func (c *Collector) collectCluster(parent context.Context, cluster *models.Cluster) (int, error) {
	clusterCtx, cancelCluster := context.WithTimeout(parent, 2*time.Minute)
	defer cancelCluster()

	adminCtx, cancelAdmin := context.WithTimeout(clusterCtx, c.adminTimeout)
	defer cancelAdmin()
	jmxCtx, cancelJMX := context.WithTimeout(clusterCtx, c.jmxTimeout)
	defer cancelJMX()

	brokerMapReady := make(chan map[string]int, 1)
	jmxResult := make(chan jmxCollectionResult, 1)
	go func() {
		stageStart := time.Now()
		logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "jmx_metrics")
		metrics, available := c.collectJMXMetricsWithBrokerMap(jmxCtx, cluster, func() map[string]int {
			select {
			case brokerMap := <-brokerMapReady:
				return brokerMap
			case <-jmxCtx.Done():
				return nil
			}
		})
		logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "jmx_metrics", "elapsed", time.Since(stageStart), "metrics", len(metrics), "available", available)
		jmxResult <- jmxCollectionResult{metrics: metrics, available: available}
	}()

	// 只取 Kafka Admin 数据，避免等待 GetClusterMetrics 内部的 JMX 请求。
	stageStart := time.Now()
	logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "cluster_metrics")
	metrics, err := c.monitorSvc.GetClusterKafkaMetrics(adminCtx, cluster.ClusterID)
	logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "cluster_metrics", "elapsed", time.Since(stageStart), "error", err)
	if err != nil {
		logger.Warn("Failed to get cluster metadata", "cluster_id", cluster.ClusterID, "error", err)
		metrics = nil
	}

	brokerHostMap := make(map[string]int)
	if metrics != nil {
		for _, broker := range metrics.Brokers {
			brokerHostMap[broker.Host] = int(broker.ID)
		}
	}
	brokerMapReady <- brokerHostMap

	stageStart = time.Now()
	logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "partition_details")
	partitionDetails, err := c.monitorSvc.GetTopicPartitionDetails(adminCtx, cluster.ClusterID)
	logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "partition_details", "elapsed", time.Since(stageStart), "count", len(partitionDetails), "error", err)
	if err != nil {
		logger.Warn("Failed to get partition details", "cluster_id", cluster.ClusterID, "error", err)
		partitionDetails = nil
	}

	var (
		adminMetrics    []victoriametrics.Metric
		activityMetrics []victoriametrics.Metric
		adminHealthy    bool
		activityWG      sync.WaitGroup
	)
	activityWG.Add(2)
	go func() {
		defer activityWG.Done()
		stageStart := time.Now()
		logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "admin_metrics")
		adminMetrics, adminHealthy = c.collectAdminMetrics(adminCtx, cluster, partitionDetails, metrics)
		logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "admin_metrics", "elapsed", time.Since(stageStart), "metrics", len(adminMetrics))
	}()
	go func() {
		defer activityWG.Done()
		if metrics == nil || len(metrics.ConsumerGroups) == 0 {
			return
		}
		stageStart := time.Now()
		logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "consumer_group_activity", "groups", len(metrics.ConsumerGroups))
		if m, err := c.collectConsumerGroupActivity(adminCtx, cluster, metrics.ConsumerGroups); err != nil {
			logger.Warn("Failed to collect consumer group activity", "component", "collector", "cluster_id", cluster.ClusterID, "elapsed", time.Since(stageStart), "error", err)
		} else {
			activityMetrics = m
			logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "consumer_group_activity", "elapsed", time.Since(stageStart), "metrics", len(m))
		}
	}()
	activityWG.Wait()

	jmxCollected := <-jmxResult
	jmxMetrics := jmxCollected.metrics
	if !adminHealthy {
		logger.Warn("AdminClient unhealthy, metrics may be partial", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName)
	}

	all := append(adminMetrics, jmxMetrics...)
	all = append(all, activityMetrics...)
	clusterIDLabel := fmt.Sprint(cluster.ClusterID)
	adminUp := 0.0
	if adminHealthy {
		adminUp = 1
	}
	all = append(all, victoriametrics.Metric{
		Name:   "kafka_cluster_collector_source_up",
		Value:  adminUp,
		Labels: map[string]string{"cluster_id": clusterIDLabel, "cluster_name": cluster.ClusterName, "source": "admin"},
	})
	jmxConfigured := len(monitor.ParseJMXExporterURLs(cluster.JMXExporterURLs)) > 0
	if jmxConfigured {
		jmxUp := 0.0
		if jmxCollected.available {
			jmxUp = 1
		}
		all = append(all, victoriametrics.Metric{
			Name:   "kafka_cluster_collector_source_up",
			Value:  jmxUp,
			Labels: map[string]string{"cluster_id": clusterIDLabel, "cluster_name": cluster.ClusterName, "source": "jmx"},
		})
	}

	// 只有 AdminClient 与已配置的 JMX 两路同时不可用时才标记异常。
	healthStatus := evaluateClusterHealth(adminHealthy, jmxConfigured, jmxCollected.available)

	// 落库健康态。使用独立 DB deadline，避免 VM 写入超时影响健康状态更新。
	if healthRepo, ok := c.clusterRepo.(repository.ClusterHealthRepository); ok {
		healthCtx, cancelHealth := context.WithTimeout(parent, 5*time.Second)
		err := healthRepo.UpdateHealthStatus(healthCtx, cluster.ClusterID, healthStatus)
		cancelHealth()
		if err != nil {
			logger.Warn("Failed to update cluster health status", "cluster_id", cluster.ClusterID, "health_status", healthStatus, "error", err)
		} else {
			logger.Debug("Cluster health status updated", "cluster_id", cluster.ClusterID, "health_status", healthStatus, "admin_healthy", adminHealthy, "jmx_available", jmxCollected.available, "jmx_configured", jmxConfigured)
		}
	} else {
		logger.Warn("Cluster repository does not support health status updates", "cluster_id", cluster.ClusterID)
	}

	writeCtx, cancelWrite := context.WithTimeout(clusterCtx, c.writeTimeout)
	defer cancelWrite()
	writeStart := time.Now()
	logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "vm_write", "metrics", len(all))
	if err := c.vmClient.Write(writeCtx, all); err != nil {
		logger.Warn("Collector stage failed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "vm_write", "elapsed", time.Since(writeStart), "error", err)
		return 0, fmt.Errorf("failed to write metrics to VM: %w", err)
	}
	logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "vm_write", "elapsed", time.Since(writeStart), "metrics", len(all))

	return len(all), nil
}

func evaluateClusterHealth(adminHealthy, jmxConfigured, jmxAvailable bool) models.ClusterHealthStatus {
	if adminHealthy && (!jmxConfigured || jmxAvailable) {
		return models.ClusterHealthHealthy
	}
	if !adminHealthy && jmxConfigured && !jmxAvailable {
		return models.ClusterHealthUnhealthy
	}
	return models.ClusterHealthDegraded
}
