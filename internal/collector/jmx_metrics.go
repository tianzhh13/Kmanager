package collector

import (
	"context"
	"strconv"
	"sync/atomic"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/service/monitor"
	"kafka-management-platform/pkg/victoriametrics"
)

// jmxBrokerMapMissTotal 累计 brokerHostMap 未命中而跳过写入的 broker 轮次（REQ-C2）。
// 包级内部计数，供 Task 12 平台自指标（kmanager_collector_*）接入；本任务不对外暴露。
var jmxBrokerMapMissTotal atomic.Int64

// collectJMXMetrics 采集 JMX Exporter 指标（per-broker 粒度）
// brokerHostMap: host → broker_id 映射，用于匹配实际 Kafka broker ID
func (c *Collector) collectJMXMetrics(ctx context.Context, cluster *models.Cluster, brokerHostMap map[string]int) []victoriametrics.Metric {
	metrics, _ := c.collectJMXMetricsWithBrokerMap(ctx, cluster, func() map[string]int { return brokerHostMap })
	return metrics
}

func (c *Collector) collectJMXMetricsWithBrokerMap(ctx context.Context, cluster *models.Cluster, brokerHostMapFn func() map[string]int) ([]victoriametrics.Metric, bool) {
	if cluster.JMXExporterURLs == "" {
		return nil, false
	}

	urls := monitor.ParseJMXExporterURLs(cluster.JMXExporterURLs)
	if len(urls) == 0 {
		return nil, false
	}

	baseLabels := map[string]string{
		"cluster_id":   strconv.FormatInt(cluster.ClusterID, 10),
		"cluster_name": cluster.ClusterName,
	}

	multiClient := monitor.NewMultiJMXClient(urls)

	var vmMetrics []victoriametrics.Metric

	// 1. 获取原始 JMX 指标
	rawMetrics, err := multiClient.FetchAllBrokerRawMetrics(ctx)
	if err != nil {
		logger.Warn("Failed to fetch JMX metrics", "cluster_id", cluster.ClusterID, "error", err)
	} else {
		var brokerHostMap map[string]int
		if brokerHostMapFn != nil {
			brokerHostMap = brokerHostMapFn()
		}

		// 构建查找索引：directMappings + brokerTopicMappings
		allDirectMap := make(map[string]string)
		for k, v := range directMappings {
			allDirectMap[k] = v
		}
		for _, dm := range dualNameMappings {
			allDirectMap[dm.OldName] = dm.VMName
			allDirectMap[dm.NewName] = dm.VMName
		}
		for k, v := range brokerTopicMappings {
			allDirectMap[k] = v
		}

		// 构建 quantile+request 查找索引
		qrMap := make(map[string]struct{ VMName, Quantile string })
		for _, qr := range quantileWithRequestMappings {
			qrMap[qr.JMXName] = struct{ VMName, Quantile string }{qr.VMName, qr.Quantile}
		}

		// 构建 quantile only 查找索引（有 quantile 但没有 request 标签的指标）
		qoMap := make(map[string]struct{ VMName, Quantile string })
		for _, qo := range quantileOnlyMappings {
			qoMap[qo.JMXName] = struct{ VMName, Quantile string }{qo.VMName, qo.Quantile}
		}

		// 构建 request+error 查找索引
		reMap := make(map[string]string)
		for _, re := range requestErrorMappings {
			reMap[re.JMXName] = re.VMName
		}

		// 构建 topic+partition 查找索引
		tpMap := make(map[string]string)
		for _, tp := range topicPartitionMappings {
			tpMap[tp.JMXName] = tp.VMName
		}

		// 构建 gc 查找索引
		gcMap := make(map[string]string)
		for _, gc := range gcMappings {
			gcMap[gc.JMXName] = gc.VMName
		}

		// 构建 pool 查找索引
		poolMap := make(map[string]string)
		for _, p := range poolMappings {
			poolMap[p.JMXName] = p.VMName
		}

		// 构建 purgatory 查找索引
		purgMap := make(map[string]string)
		for _, p := range purgatoryMappings {
			purgMap[p.JMXName] = p.VMName
		}

		for _, broker := range rawMetrics {
			// brokerHostMap 未命中（AdminClient 元数据缺失或 host 不匹配）：
			// 记录失败计数并降级为 JMX URL 下标回退写入（原重构前的既有行为）。
			// 2026-12-11 修复：REQ-C2 的「整台跳过」会把 host 别名/IP 不一致等
			// 可恢复部署差异放大为全集群 JMX 数据消失（线上集群概览/Broker 监控
			// 全部图表无数据），数据可用性优先于 broker_id 纯度；真实映射存在时
			// 仍走上面的 actualBrokerID 路径。
			actualBrokerID, mapped := brokerHostMap[broker.BrokerHost]
			if !mapped {
				jmxBrokerMapMissTotal.Add(1)
				logger.Warn("JMX broker host not matched AdminClient metadata, falling back to URL index",
					"component", "collector",
					"cluster_id", cluster.ClusterID,
					"broker_host", broker.BrokerHost,
					"fallback_broker_id", broker.BrokerID)
				actualBrokerID = broker.BrokerID
			}
			brokerLabels := make(map[string]string)
			for k, v := range baseLabels {
				brokerLabels[k] = v
			}
			brokerLabels["broker_id"] = strconv.Itoa(actualBrokerID)
			brokerLabels["broker_host"] = broker.BrokerHost

			for _, m := range broker.Metrics {
				// 1. quantile+request 模式
				if qr, ok := qrMap[m.Name]; ok {
					if quantile, qok := m.Labels["quantile"]; qok && quantile == qr.Quantile {
						if request, rok := m.Labels["request"]; rok {
							labels := copyLabels(brokerLabels)
							labels["request"] = request
							vmMetrics = append(vmMetrics, victoriametrics.Metric{
								Name: qr.VMName, Value: m.Value, Labels: labels,
							})
						}
					}
					continue
				}

				// 1.5 quantile only 模式（有 quantile 但没有 request 标签）
				if qo, ok := qoMap[m.Name]; ok {
					if quantile, qok := m.Labels["quantile"]; qok && quantile == qo.Quantile {
						vmMetrics = append(vmMetrics, victoriametrics.Metric{
							Name: qo.VMName, Value: m.Value, Labels: brokerLabels,
						})
					}
					continue
				}

				// 2. request+error 模式
				if vmName, ok := reMap[m.Name]; ok {
					if request, rok := m.Labels["request"]; rok {
						if errVal, eok := m.Labels["error"]; eok {
							labels := copyLabels(brokerLabels)
							labels["request"] = request
							labels["error"] = errVal
							vmMetrics = append(vmMetrics, victoriametrics.Metric{
								Name: vmName, Value: m.Value, Labels: labels,
							})
						}
					}
					continue
				}

				// 3. topic+partition 模式
				if vmName, ok := tpMap[m.Name]; ok {
					labels := copyLabels(brokerLabels)
					if topic, tok := m.Labels["topic"]; tok {
						labels["topic"] = topic
					}
					if partition, pok := m.Labels["partition"]; pok {
						labels["partition"] = partition
					}
					vmMetrics = append(vmMetrics, victoriametrics.Metric{
						Name: vmName, Value: m.Value, Labels: labels,
					})
					continue
				}

				// 4. gc 标签模式
				if vmName, ok := gcMap[m.Name]; ok {
					labels := copyLabels(brokerLabels)
					if gc, gok := m.Labels["gc"]; gok {
						labels["gc"] = gc
					}
					vmMetrics = append(vmMetrics, victoriametrics.Metric{
						Name: vmName, Value: m.Value, Labels: labels,
					})
					continue
				}

				// 5. pool 标签模式
				if vmName, ok := poolMap[m.Name]; ok {
					labels := copyLabels(brokerLabels)
					if pool, pok := m.Labels["pool"]; pok {
						labels["pool"] = pool
					}
					vmMetrics = append(vmMetrics, victoriametrics.Metric{
						Name: vmName, Value: m.Value, Labels: labels,
					})
					continue
				}

				// 6. purgatory 标签模式
				if vmName, ok := purgMap[m.Name]; ok {
					labels := copyLabels(brokerLabels)
					if purg, pok := m.Labels["purgatory"]; pok {
						labels["purgatory"] = purg
					}
					vmMetrics = append(vmMetrics, victoriametrics.Metric{
						Name: vmName, Value: m.Value, Labels: labels,
					})
					continue
				}

				// 7. 直接映射
				if vmName, ok := allDirectMap[m.Name]; ok {
					vmMetrics = append(vmMetrics, victoriametrics.Metric{
						Name: vmName, Value: m.Value, Labels: brokerLabels,
					})
				}
			}
		}
	}

	if len(vmMetrics) > 0 {
		logger.Info("Collected JMX metrics", "component", "collector", "cluster_id", cluster.ClusterID, "metrics", len(vmMetrics))
	}

	return vmMetrics, err == nil && len(rawMetrics) > 0
}
