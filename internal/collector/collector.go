package collector

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"kafka-management-platform/internal/config"
	"kafka-management-platform/internal/logger"
	platformmetrics "kafka-management-platform/internal/metrics"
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

	vmClient := victoriametrics.NewClientWithOptions(
		cfg.VictoriaMetrics.WriteURL,
		cfg.VictoriaMetrics.QueryURL,
		cfg.VictoriaMetrics.Enabled,
		victoriametrics.ClientOptions{
			QueryTimeout: time.Duration(cfg.VictoriaMetrics.QueryTimeout) * time.Second,
			WriteRetry:   cfg.VictoriaMetrics.WriteRetry,
		},
	)

	// base dir 来自统一配置源 kerberos.base_dir（Task 15.2）
	kerberosBaseDir := cfg.Kerberos.BaseDir
	if kerberosBaseDir == "" {
		kerberosBaseDir = "./kerberos"
	}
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

		// 关闭所有 Admin Client（池化连接统一回收）
		c.adminPool.Range(func(key, value interface{}) bool {
			if pooled, ok := value.(*pooledAdminClient); ok && pooled.client != nil {
				pooled.client.Close()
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

// ── AdminClient 连接池（Task 11.1 / design D8/REQ-F1）────────────────────────
// 对齐 sync_worker.pooledAdminClient 模式：按 cluster_id 缓存，TestConnection 探活，
// 复用超过阈值主动轮换（避免长期复用同一组连接反复命中对端静默回收）。
// client 由池持有——单轮采集只借用（defer release），不关闭。

const adminClientMaxReuse = 100

type pooledAdminClient struct {
	client   *kafka.AdminClient
	uses     int
	borrows  atomic.Int64  // 在借计数：>0 时其他 goroutine 正在使用，本条目不可关闭
	creating chan struct{} // 非 nil：其他 goroutine 正在建连，等待其完成
	closed   atomic.Bool   // 关闭权唯一化：失效/轮换/Stop 竞争时只关一次
}

// retire 从池语义上淘汰该条目：置 closed 标记并仅在无借用者时立即关闭。
// 有借用者在途时不关闭——最后一个 release（见 releaseAdminClient）负责关闭本 client。
func (p *pooledAdminClient) retire() {
	p.closed.Store(true)
	if p.borrows.Load() == 0 && p.client != nil {
		p.client.Close()
	}
}

// acquireAdminClient 获取集群的池化 AdminClient。返回 (client, ok)；
// ok=false 表示建连失败或等待超时，调用方应回退独立建连路径（与原行为一致）。
func (c *Collector) acquireAdminClient(ctx context.Context, cluster *models.Cluster) (*kafka.AdminClient, bool) {
	for {
		value, exists := c.adminPool.Load(cluster.ClusterID)
		if !exists {
			entry := &pooledAdminClient{creating: make(chan struct{})}
			if actual, loaded := c.adminPool.LoadOrStore(cluster.ClusterID, entry); loaded {
				value = actual // 他人抢先建条目，转入其等待/复用分支
			} else {
				client, err := c.monitorSvc.CreateAdminClientForCluster(ctx, cluster.ClusterID)
				close(entry.creating)
				if err != nil {
					c.adminPool.Delete(cluster.ClusterID)
					logger.Warn("Failed to create pooled admin client", "component", "collector", "cluster_id", cluster.ClusterID, "error", err)
					return nil, false
				}
				entry.client = client
				entry.uses = 1
				logger.Debug("Pooled admin client created", "component", "collector", "cluster_id", cluster.ClusterID)
				return client, true
			}
		}

		pooled, ok := value.(*pooledAdminClient)
		if !ok {
			return nil, false
		}
		if pooled.creating != nil {
			select {
			case <-pooled.creating:
			case <-ctx.Done():
				return nil, false
			}
		}
		if pooled.client == nil {
			// 建连失败的占位条目已被清理；若仍残留则移除后重试一轮
			c.adminPool.CompareAndDelete(cluster.ClusterID, pooled)
			continue
		}
		if err := pooled.client.TestConnection(); err != nil {
			logger.Info("Pooled admin client stale, recreating", "component", "collector", "cluster_id", cluster.ClusterID, "error", err)
			c.adminPool.Delete(cluster.ClusterID)
			pooled.retire()
			continue
		}
		pooled.uses++
		if pooled.uses > adminClientMaxReuse {
			logger.Info("Pooled admin client reached max reuse, rotating", "component", "collector", "cluster_id", cluster.ClusterID, "uses", pooled.uses)
			c.adminPool.Delete(cluster.ClusterID)
			pooled.retire()
			continue
		}
		pooled.borrows.Add(1)
		return pooled.client, true
	}
}

// releaseAdminClient 归还借用引用。正常情况（条目仍在池中且指向同一 client）为 no-op——
// 连接归池所有、跨轮复用，由 Stop/轮换路径统一关闭。条目在借用期间被替换或移除时，
// 借出方必须自行关闭本 client，否则连接泄漏（原 per-call Close 语义的等价替代）。
func (c *Collector) releaseAdminClient(clusterID int64, client *kafka.AdminClient) {
	if client == nil {
		return
	}
	value, exists := c.adminPool.Load(clusterID)
	if exists {
		if pooled, ok := value.(*pooledAdminClient); ok && pooled.client == client && !pooled.closed.Load() {
			pooled.borrows.Add(-1) // 仍在池中：不关闭，跨轮复用
			return
		}
	}
	// 条目已淘汰/换指向：借出方负责关闭（幂等保护下双关无害，Close 返回 error 被忽略）
	client.Close()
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
		lagFailsBefore := monitor.FailureStats().EndOffsetFetchFailures() + monitor.FailureStats().GroupMetaFailures()
		metricCount, err := c.collectCluster(c.ctx, cluster)
		lagFailsDelta := monitor.FailureStats().EndOffsetFetchFailures() + monitor.FailureStats().GroupMetaFailures() - lagFailsBefore
		if err != nil {
			logger.Error("Failed to collect cluster", "component", "collector", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName, "elapsed", time.Since(start), "error", err)
		} else {
			logger.Info("Cluster collection completed", "component", "collector", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName, "metrics", metricCount, "elapsed", time.Since(start))
		}

		// Task 12.3（REQ-E1）：每集群更新进程内自指标快照，并把 kmanager_collector_*
		// 序列随本轮业务数据写入 VM（app="kmanager" 标签与 PromQL 注册表约定一致）。
		c.recordSelfMetrics(time.Since(start), metricCount, err != nil, lagFailsDelta)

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

// recordSelfMetrics 每集群采集结束后更新自观测快照（Task 12.3 / REQ-E1）：
// gauge/counter 走进程内注册表（GET /metrics 暴露），同时把当前快照转换为
// kmanager_collector_* 序列写入 VM，供 VM 侧长期留存与告警查询。
// VM 写失败仅记日志——自指标不得影响业务采集。
func (c *Collector) recordSelfMetrics(roundDuration time.Duration, seriesWritten int, vmWriteFailed bool, lagFetchFailures int64) {
	platformmetrics.RecordCollectorRound(platformmetrics.CollectorSnapshot{
		RoundDurationSeconds: roundDuration.Seconds(),
		SeriesWritten:        int64(seriesWritten),
		VMWriteFailed:        vmWriteFailed,
		LagFetchFailures:     lagFetchFailures,
	})

	if c.vmClient == nil || !c.vmClient.IsEnabled() {
		return
	}
	self := platformmetrics.BuildSelfMetrics(map[string]string{"app": "kmanager"})
	if len(self) == 0 {
		return
	}
	writeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := c.vmClient.Write(writeCtx, self); err != nil {
		logger.Warn("Failed to write collector self metrics", "component", "collector", "error", err)
	}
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

	// Task 11.1（design D8/REQ-F1）：单轮采集复用一个池化 AdminClient，
	// 消除每调用一次建一个连接的连接风暴；获取失败回退独立建连路径（与原行为一致）。
	adminClient, pooled := c.acquireAdminClient(adminCtx, cluster)
	if !pooled {
		logger.Debug("Collector admin client not pooled; falling back to per-call clients", "component", "collector", "cluster_id", cluster.ClusterID)
	} else {
		// 常驻池化连接每轮保活（与 sync_worker 同理）：池化 client 的连接跨轮复用，
		// 不常被业务请求触到的连接容易被 broker 按 connections.max.idle.ms 回收，
		// 表现为 GetOffset 等请求静默失败 → end-offset/lag 序列整轮跳过（2026-12-11 修复）。
		adminClient.KeepAliveBrokers()
	}
	defer c.releaseAdminClient(cluster.ClusterID, adminClient)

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
	var metrics *monitor.ClusterMetricsResponse
	var err error
	if adminClient != nil {
		metrics, err = c.monitorSvc.GetClusterKafkaMetricsWithAdmin(adminCtx, cluster.ClusterID, adminClient)
	} else {
		metrics, err = c.monitorSvc.GetClusterKafkaMetrics(adminCtx, cluster.ClusterID)
	}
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
	var partitionDetails []kafka.TopicPartitionInfo
	if adminClient != nil {
		partitionDetails, err = c.monitorSvc.GetTopicPartitionDetailsWithAdmin(adminCtx, adminClient)
	} else {
		partitionDetails, err = c.monitorSvc.GetTopicPartitionDetails(adminCtx, cluster.ClusterID)
	}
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
		adminMetrics, adminHealthy = c.collectAdminMetrics(adminCtx, cluster, partitionDetails, metrics, adminClient)
		logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "admin_metrics", "elapsed", time.Since(stageStart), "metrics", len(adminMetrics))
	}()
	go func() {
		defer activityWG.Done()
		if metrics == nil || len(metrics.ConsumerGroups) == 0 {
			return
		}
		stageStart := time.Now()
		logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "consumer_group_activity", "groups", len(metrics.ConsumerGroups))
		if m, err := c.collectConsumerGroupActivity(adminCtx, cluster, metrics.ConsumerGroups, adminClient); err != nil {
			logger.Warn("Failed to collect consumer group activity", "component", "collector", "cluster_id", cluster.ClusterID, "elapsed", time.Since(stageStart), "error", err)
		} else {
			activityMetrics = m
			logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "consumer_group_activity", "elapsed", time.Since(stageStart), "metrics", len(m))
		}
	}()
	activityWG.Wait()

	// 磁盘容量阶段（方案 B）：远程 DescribeLogDirs v4 → gauge，复用池化连接
	logDirMetrics, logDirsOK := c.collectLogDirMetrics(adminCtx, cluster, adminClient)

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
	// 磁盘容量源可用性（broker < 3.3 或采集失败时为 0，巡检侧据此标「未评估」）
	all = append(all, logDirMetrics...)
	logDirsUp := 0.0
	if logDirsOK {
		logDirsUp = 1
	}
	all = append(all, victoriametrics.Metric{
		Name:   "kafka_cluster_collector_source_up",
		Value:  logDirsUp,
		Labels: map[string]string{"cluster_id": clusterIDLabel, "cluster_name": cluster.ClusterName, "source": "logdirs"},
	})

	// 健康判定（REQ-A5）：AdminClient 探测失败即 unhealthy，无论 JMX 是否配置；
	// Admin 正常但已配置的 JMX 不可用 → degraded。
	healthStatus := evaluateClusterHealth(adminHealthy, jmxConfigured, jmxCollected.available)

	// JMX 名字覆盖诊断（2026-12-11）：注册表查询名字必须在本轮实际写入的名字集合中，
	// 缺失即 WARN 点名 key→名字（采集成功但图表空的典型根因，部署侧贴日志即可定位）。
	if len(all) > 0 {
		monitor.LogJMXNameCoverageGaps(cluster.ClusterID, all)
	}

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

// evaluateClusterHealth 判定集群健康态（REQ-A5 / design §4.3）：
//   - AdminClient 探测失败即 Unhealthy（无论 JMX 是否配置）——AdminClient 是唯一必配
//     探测源，其失败意味着元数据/偏移等核心采集全部不可用；
//   - AdminClient 正常但已配置的 JMX 不可用 → Degraded；
//   - 其余 → Healthy。
//
// 健康态字符串值不变，仅调整判定逻辑，前端展示与落库无需改动。
func evaluateClusterHealth(adminHealthy, jmxConfigured, jmxAvailable bool) models.ClusterHealthStatus {
	if !adminHealthy {
		return models.ClusterHealthUnhealthy
	}
	if jmxConfigured && !jmxAvailable {
		return models.ClusterHealthDegraded
	}
	return models.ClusterHealthHealthy
}
