package collector

import (
	"context"
	"errors"
	"strconv"
	"time"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/pkg/kafka"
	"kafka-management-platform/pkg/victoriametrics"
)

// collectLogDirMetrics 磁盘容量采集阶段（方案 B，2026-12-18）：
// 远程 DescribeLogDirs v4（Kafka >= 3.3）→ total/usable/usage_ratio gauge 上报 VM。
//
// 设计要点：
//   - 复用池化 AdminClient 的现有连接，broker 级显式 v4 请求，不改全局 Config.Version；
//   - broker < 3.3 返回 ErrLogDirsUnsupported → 本阶段不可用（source_up=0），
//     巡检侧将磁盘项标「未评估」，不以 0 值伪装健康；
//   - 历史序列天然进 VM，巡检「容量趋势（预计写满天数）」项直接用 deriv 计算；
//   - 只读请求，不产生任何变更。
func (c *Collector) collectLogDirMetrics(ctx context.Context, cluster *models.Cluster, adminClient *kafka.AdminClient) ([]victoriametrics.Metric, bool) {
	stageStart := time.Now()
	logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "log_dir_capacity")

	// 池化 client 不可用时回退独立建连（与 admin 阶段同模式）
	if adminClient == nil {
		fresh, err := c.monitorSvc.CreateAdminClientForCluster(ctx, cluster.ClusterID)
		if err != nil {
			logger.Warn("Failed to create admin client for log dir capacity", "component", "collector", "cluster_id", cluster.ClusterID, "error", err)
			return nil, false
		}
		defer fresh.Close()
		adminClient = fresh
	}

	dirs, err := adminClient.DescribeLogDirsCapacity()
	if err != nil {
		if errors.Is(err, kafka.ErrLogDirsUnsupported) {
			// 老版本 broker 属预期内降级，Debug 级别避免每轮刷屏
			logger.Debug("DescribeLogDirs v4 unsupported (broker < 3.3), disk metrics skipped",
				"component", "collector", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName)
		} else {
			logger.Warn("Failed to describe log dir capacity", "component", "collector", "cluster_id", cluster.ClusterID, "error", err)
		}
		logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "log_dir_capacity", "elapsed", time.Since(stageStart), "available", false)
		return nil, false
	}

	baseLabels := map[string]string{
		"cluster_id":   strconv.FormatInt(cluster.ClusterID, 10),
		"cluster_name": cluster.ClusterName,
	}

	var vmMetrics []victoriametrics.Metric
	for _, d := range dirs {
		labels := copyLabels(baseLabels)
		labels["broker_id"] = strconv.FormatInt(int64(d.BrokerID), 10)
		labels["path"] = d.Path
		vmMetrics = append(vmMetrics,
			victoriametrics.Metric{Name: "kafka_log_dir_total_bytes", Value: float64(d.TotalBytes), Labels: labels},
			victoriametrics.Metric{Name: "kafka_log_dir_usable_bytes", Value: float64(d.UsableBytes), Labels: labels},
			victoriametrics.Metric{Name: "kafka_log_dir_usage_ratio", Value: d.UsageRatio(), Labels: labels},
		)
	}

	logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "log_dir_capacity", "elapsed", time.Since(stageStart), "dirs", len(dirs), "metrics", len(vmMetrics), "available", true)
	return vmMetrics, true
}
