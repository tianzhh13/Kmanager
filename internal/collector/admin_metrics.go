package collector

import (
	"context"
	"strconv"
	"strings"
	"time"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/service/monitor"
	"kafka-management-platform/pkg/kafka"
	"kafka-management-platform/pkg/victoriametrics"
)

// collectAdminMetrics 采集 AdminClient 指标（元数据 + 消费者组 + 分区 Offset）。
// adminClient 非 nil 时复用 collector 池化共享连接（Task 11.1 / design D8），不再建连。
// 返回指标列表和 bool 表示 AdminClient 是否健康（能拿到 broker 数据）
func (c *Collector) collectAdminMetrics(ctx context.Context, cluster *models.Cluster, partitionDetails []kafka.TopicPartitionInfo, metrics *monitor.ClusterMetricsResponse, adminClient *kafka.AdminClient) ([]victoriametrics.Metric, bool) {
	// 复用 collectCluster 已获取的集群指标，避免对同一集群重复建立 AdminClient 并查询元数据。
	if metrics == nil {
		logger.Warn("Skipping AdminClient metrics because cluster metadata is unavailable", "component", "collector", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName)
		return nil, false
	}

	// 判断 AdminClient 是否真正拿到了数据
	adminHealthy := metrics.BrokerCount > 0
	if !adminHealthy {
		logger.Warn("AdminClient returned empty data (broker_count=0), cluster may be unreachable",
			"component", "collector", "cluster_id", cluster.ClusterID, "cluster_name", cluster.ClusterName,
			"kafka_exporter_available", metrics.KafkaExporterAvailable)
	}

	baseLabels := map[string]string{
		"cluster_id":   strconv.FormatInt(cluster.ClusterID, 10),
		"cluster_name": cluster.ClusterName,
	}

	var vmMetrics []victoriametrics.Metric

	// 2. 集群级元数据指标
	vmMetrics = append(vmMetrics,
		victoriametrics.Metric{Name: "kafka_broker_count", Value: float64(metrics.BrokerCount), Labels: baseLabels},
		victoriametrics.Metric{Name: "kafka_topic_count", Value: float64(metrics.TopicCount), Labels: baseLabels},
		victoriametrics.Metric{Name: "kafka_consumer_group_count", Value: float64(len(metrics.ConsumerGroups)), Labels: baseLabels},
	)

	// 3. Broker 信息指标（用于 Broker 监控 Tab 筛选）
	for _, broker := range metrics.Brokers {
		brokerLabels := copyLabels(baseLabels)
		brokerLabels["broker_id"] = strconv.FormatInt(int64(broker.ID), 10)
		brokerLabels["broker_host"] = broker.Host
		brokerLabels["broker_port"] = strconv.FormatInt(int64(broker.Port), 10)
		if broker.Rack != "" {
			brokerLabels["broker_rack"] = broker.Rack
		}
		// kafka_broker_info 是一个 info 类型指标，值固定为 1
		vmMetrics = append(vmMetrics,
			victoriametrics.Metric{Name: "kafka_broker_info", Value: 1, Labels: brokerLabels},
		)
	}

	// 4. Topic 分区数指标
	stageStart := time.Now()
	logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "topic_partition_count")
	topicPartitions, err := c.topicPartitionCountFor(ctx, cluster.ClusterID, adminClient)
	logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "topic_partition_count", "elapsed", time.Since(stageStart), "topics", len(topicPartitions), "error", err)
	if err == nil {
		for topic, partitionCount := range topicPartitions {
			labels := copyLabels(baseLabels)
			labels["topic"] = topic
			vmMetrics = append(vmMetrics,
				victoriametrics.Metric{Name: "kafka_topic_partitions", Value: float64(partitionCount), Labels: labels},
			)
		}
	} else {
		logger.Warn("Failed to get topic partition count", "cluster_id", cluster.ClusterID, "error", err)
	}

	// 5. 分区详情指标（副本、ISR、Leader、Offset 等）
	if len(partitionDetails) > 0 {
		// 构建 topic -> partitions 映射用于获取 offset
		tpMap := make(map[string][]int32)
		for _, pd := range partitionDetails {
			tpMap[pd.Topic] = append(tpMap[pd.Topic], pd.Partition)
		}

		// 获取所有分区的 LogEndOffset
		stageStart := time.Now()
		logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "partition_end_offsets", "topics", len(tpMap))
		endOffsets, err := c.partitionOffsetsFor(ctx, cluster.ClusterID, tpMap, adminClient)
		logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "partition_end_offsets", "elapsed", time.Since(stageStart), "error", err)
		if err != nil {
			logger.Warn("Failed to get end offsets", "cluster_id", cluster.ClusterID, "error", err)
		}

		// 获取所有分区的 LogStartOffset
		stageStart = time.Now()
		logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "partition_start_offsets", "topics", len(tpMap))
		startOffsets, err := c.partitionStartOffsetsFor(ctx, cluster.ClusterID, tpMap, adminClient)
		logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "partition_start_offsets", "elapsed", time.Since(stageStart), "error", err)
		if err != nil {
			logger.Warn("Failed to get start offsets", "cluster_id", cluster.ClusterID, "error", err)
		}

		// 分区 offset 序列。失败语义（REQ-A2 / design §4.1）：offset 结果 map
		// 仅回填拉取成功的分区，缺失的分区即为本轮拉取失败——跳过该分区的
		// offset 序列写入（不以 0 值伪装），本轮跳过条数记入日志与失败计数
		//（monitor.FailureStats，供 Task 12 自指标接入）。
		skippedOffsetSeries := 0
		for _, pd := range partitionDetails {
			labels := copyLabels(baseLabels)
			labels["topic"] = pd.Topic
			labels["partition"] = strconv.FormatInt(int64(pd.Partition), 10)

			// 分区副本数
			vmMetrics = append(vmMetrics,
				victoriametrics.Metric{Name: "kafka_topic_partition_replicas", Value: float64(len(pd.Replicas)), Labels: labels},
			)

			// ISR 数量
			vmMetrics = append(vmMetrics,
				victoriametrics.Metric{Name: "kafka_topic_partition_in_sync_replica", Value: float64(len(pd.ISR)), Labels: labels},
			)

			// 是否是首选 Leader（1 或 0）
			preferredLeaderValue := float64(0)
			if pd.IsPreferredLeader {
				preferredLeaderValue = 1
			}
			vmMetrics = append(vmMetrics,
				victoriametrics.Metric{Name: "kafka_topic_partition_leader_is_preferred", Value: preferredLeaderValue, Labels: labels},
			)

			// 是否未同步（1 或 0）
			underReplicatedValue := float64(0)
			if pd.UnderReplicated {
				underReplicatedValue = 1
			}
			vmMetrics = append(vmMetrics,
				victoriametrics.Metric{Name: "kafka_topic_partition_under_replicated_partition", Value: underReplicatedValue, Labels: labels},
			)

			// 当前偏移量（LogEndOffset）与最旧偏移量（LogStartOffset）：
			// 拉取失败的分区跳过对应序列，不再写 0
			var skipped int
			vmMetrics, skipped = appendPartitionOffsetSeries(vmMetrics, labels, endOffsets, startOffsets, pd.Topic, pd.Partition)
			skippedOffsetSeries += skipped
		}

		if skippedOffsetSeries > 0 {
			monitor.FailureStats().RecordPartitionOffsetSkips(int64(skippedOffsetSeries))
			logger.Warn("Skipped partition offset series due to offset fetch failures",
				"component", "collector",
				"cluster_id", cluster.ClusterID,
				"cluster_name", cluster.ClusterName,
				"skipped_series", skippedOffsetSeries)
		}
	}

	// 5.1 Per-Broker Leader/Replica 数量（纯 AdminClient 计算指标，不依赖 JMX）
	if len(partitionDetails) > 0 {
		leaderCount := make(map[int32]int)
		replicaCount := make(map[int32]int)
		for _, pd := range partitionDetails {
			leaderCount[pd.Leader]++
			for _, replica := range pd.Replicas {
				replicaCount[replica]++
			}
		}

		for _, broker := range metrics.Brokers {
			brokerLabels := copyLabels(baseLabels)
			brokerLabels["broker_id"] = strconv.FormatInt(int64(broker.ID), 10)
			brokerLabels["broker_host"] = broker.Host

			vmMetrics = append(vmMetrics,
				victoriametrics.Metric{Name: "kafka_broker_leader_count", Value: float64(leaderCount[broker.ID]), Labels: brokerLabels},
				victoriametrics.Metric{Name: "kafka_broker_replica_count", Value: float64(replicaCount[broker.ID]), Labels: brokerLabels},
			)
		}
	}

	// 6. 消费者组详细指标
	var totalLag int64
	for _, cg := range metrics.ConsumerGroups {
		// 跳过内部消费者组
		if strings.HasPrefix(cg.GroupID, "__") {
			continue
		}

		// 消费者组成员数
		cgLabels := copyLabels(baseLabels)
		cgLabels["consumergroup"] = cg.GroupID
		vmMetrics = append(vmMetrics,
			victoriametrics.Metric{Name: "kafka_consumergroup_members", Value: float64(cg.Members), Labels: cgLabels},
		)

		// lag 可用性标记（REQ-A1 / Task 7.1）：每组写
		// kafka_consumer_group_lag_up{cluster_id,consumergroup} 1/0
		//（1=该组本轮全部分区 offset 拉取成功，0=本轮存在拉取失败）。
		// 失败分区的 lag 序列已在 service 侧跳过（不产出任何序列），此处仅产出可用性标记。
		lagUp := float64(0)
		if cg.LagAvailable {
			lagUp = 1
		}
		vmMetrics = append(vmMetrics,
			victoriametrics.Metric{Name: "kafka_consumer_group_lag_up", Value: lagUp, Labels: cgLabels},
		)

		// 按 Topic 汇总的 Lag
		for _, topicLag := range cg.Topics {
			// 跳过内部 Topic
			if strings.HasPrefix(topicLag.Topic, "__") {
				continue
			}

			topicLabels := copyLabels(baseLabels)
			topicLabels["consumergroup"] = cg.GroupID
			topicLabels["topic"] = topicLag.Topic
			vmMetrics = append(vmMetrics,
				victoriametrics.Metric{Name: "kafka_consumergroup_lag_sum", Value: float64(topicLag.Lag), Labels: topicLabels},
			)

			// 分区级别的 Lag 和 current_offset
			for _, partitionLag := range topicLag.Partitions {
				partitionLabels := copyLabels(topicLabels)
				partitionLabels["partition"] = strconv.FormatInt(int64(partitionLag.Partition), 10)
				vmMetrics = append(vmMetrics,
					victoriametrics.Metric{Name: "kafka_consumergroup_lag", Value: float64(partitionLag.Lag), Labels: partitionLabels},
					victoriametrics.Metric{Name: "kafka_consumergroup_current_offset", Value: float64(partitionLag.CurrentOffset), Labels: partitionLabels},
				)
				// 写入 lag_seconds（仅对有值的分区）
				if partitionLag.LagSeconds >= 0 {
					vmMetrics = append(vmMetrics,
						victoriametrics.Metric{Name: "kafka_consumergroup_lag_seconds", Value: float64(partitionLag.LagSeconds), Labels: partitionLabels},
					)
				}
			}
		}

		totalLag += cg.TotalLag
	}

	// 写入总延迟
	vmMetrics = append(vmMetrics,
		victoriametrics.Metric{Name: "kafka_total_lag", Value: float64(totalLag), Labels: baseLabels},
	)

	logger.Info("Collected admin metrics",
		"component", "collector",
		"cluster_id", cluster.ClusterID,
		"cluster_name", cluster.ClusterName,
		"metrics", len(vmMetrics),
		"brokers", metrics.BrokerCount,
		"topics", metrics.TopicCount,
		"consumer_groups", len(metrics.ConsumerGroups),
		"healthy", adminHealthy)

	return vmMetrics, adminHealthy
}

// lookupPartitionOffset 从分区 offset 结果中查找条目。
// 结果 map 仅包含拉取成功的分区（AdminClient 对失败分区静默跳过、不回填条目），
// 缺失即视为本轮拉取失败（失败语义契约，REQ-A2）。
func lookupPartitionOffset(offsets map[string]map[int32]int64, topic string, partition int32) (int64, bool) {
	if offsets[topic] == nil {
		return 0, false
	}
	offset, ok := offsets[topic][partition]
	return offset, ok
}

// appendPartitionOffsetSeries 组装单个分区的 current/oldest offset 序列。
// 失败语义（REQ-A2 / design §4.1）：结果 map 缺失的分区视为本轮拉取失败，
// 跳过对应序列写入（不以 0 值伪装），返回追加后的切片与跳过的序列条数。
func appendPartitionOffsetSeries(dst []victoriametrics.Metric, labels map[string]string, endOffsets, startOffsets map[string]map[int32]int64, topic string, partition int32) ([]victoriametrics.Metric, int) {
	skipped := 0

	// 当前偏移量（LogEndOffset）
	if offset, ok := lookupPartitionOffset(endOffsets, topic, partition); ok {
		dst = append(dst,
			victoriametrics.Metric{Name: "kafka_topic_partition_current_offset", Value: float64(offset), Labels: labels},
		)
	} else {
		skipped++
	}

	// 最旧偏移量（LogStartOffset）
	if offset, ok := lookupPartitionOffset(startOffsets, topic, partition); ok {
		dst = append(dst,
			victoriametrics.Metric{Name: "kafka_topic_partition_oldest_offset", Value: float64(offset), Labels: labels},
		)
	} else {
		skipped++
	}

	return dst, skipped
}

// copyLabels 复制标签 map
func copyLabels(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// ── AdminClient 复用分发（Task 11.1 / design D8）────────────────────────────
// adminClient 非 nil 时走池化共享连接（collector 单轮一次建连），否则回退独立建连路径。

// freshRetryCtx 失败重试用的独立 deadline（不复用已消耗的 adminCtx 预算）。
func (c *Collector) freshRetryCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), c.adminTimeout)
}

func (c *Collector) topicPartitionCountFor(ctx context.Context, clusterID int64, adminClient *kafka.AdminClient) (map[string]int32, error) {
	if adminClient != nil {
		return c.monitorSvc.GetTopicPartitionCountWithAdmin(ctx, adminClient)
	}
	return c.monitorSvc.GetTopicPartitionCount(ctx, clusterID)
}

// partitionOffsetsFor 拉取 LogEndOffset；池化路径整体失败时回退独立建连
// 重试一次（全新 deadline，排除池化连接陈旧/预算耗尽导致的静默失败，2026-12-11 修复）。
func (c *Collector) partitionOffsetsFor(ctx context.Context, clusterID int64, tpMap map[string][]int32, adminClient *kafka.AdminClient) (map[string]map[int32]int64, error) {
	if adminClient != nil {
		offsets, err := c.monitorSvc.GetTopicPartitionOffsetsWithAdmin(ctx, adminClient, tpMap)
		if err == nil {
			return offsets, nil
		}
		logger.Warn("Pooled end-offset fetch failed; retrying with a fresh AdminClient",
			"component", "collector", "cluster_id", clusterID, "error", err)
		retryCtx, cancel := c.freshRetryCtx()
		defer cancel()
		return c.monitorSvc.GetTopicPartitionOffsets(retryCtx, clusterID, tpMap)
	}
	return c.monitorSvc.GetTopicPartitionOffsets(ctx, clusterID, tpMap)
}

// partitionStartOffsetsFor 拉取 LogStartOffset；失败语义同上（最旧 offset 缺失
// 不影响核心 lag，仅 oldest 系列跳过，整体失败同样回退重试一次）。
func (c *Collector) partitionStartOffsetsFor(ctx context.Context, clusterID int64, tpMap map[string][]int32, adminClient *kafka.AdminClient) (map[string]map[int32]int64, error) {
	if adminClient != nil {
		offsets, err := c.monitorSvc.GetTopicPartitionStartOffsetsWithAdmin(ctx, adminClient, tpMap)
		if err == nil {
			return offsets, nil
		}
		logger.Warn("Pooled start-offset fetch failed; retrying with a fresh AdminClient",
			"component", "collector", "cluster_id", clusterID, "error", err)
		retryCtx, cancel := c.freshRetryCtx()
		defer cancel()
		return c.monitorSvc.GetTopicPartitionStartOffsets(retryCtx, clusterID, tpMap)
	}
	return c.monitorSvc.GetTopicPartitionStartOffsets(ctx, clusterID, tpMap)
}
