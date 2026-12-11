package monitor

import (
	"context"
	"fmt"
	"io"
	"net/http"
	neturl "net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// promMetricPattern 预编译的 Prometheus 格式匹配正则
var promMetricPattern = regexp.MustCompile(`^([a-zA-Z_:][a-zA-Z0-9_:]*)((?:\{[^}]*\})?)?\s+([0-9eE.+-]+|NaN|\+Inf|-Inf)$`)

// JMXMetric JMX 指标
type JMXMetric struct {
	Name   string            `json:"name"`
	Value  float64           `json:"value"`
	Labels map[string]string `json:"labels"`
}

// BrokerMetrics Broker 指标汇总（集群维度，聚合所有 Broker）
type BrokerMetrics struct {
	// 吞吐量（集群汇总）
	MessagesInPerSec float64 `json:"messages_in_per_sec"`
	BytesInPerSec    float64 `json:"bytes_in_per_sec"`
	BytesOutPerSec   float64 `json:"bytes_out_per_sec"`

	// 副本状态（取第一个 Broker 的值，因为是集群级别的）
	UnderReplicatedPartitions float64 `json:"under_replicated_partitions"`
	ISRShrinksPerSec          float64 `json:"isr_shrinks_per_sec"`
	ISRExpandsPerSec          float64 `json:"isr_expands_per_sec"`

	// Controller（集群只有一个 Active Controller）
	ActiveControllerCount  float64 `json:"active_controller_count"`
	OfflinePartitionsCount float64 `json:"offline_partitions_count"`

	// 请求（集群汇总）
	TotalProduceRequestsPerSec float64 `json:"total_produce_requests_per_sec"`
	TotalFetchRequestsPerSec   float64 `json:"total_fetch_requests_per_sec"`
	RequestQueueSize           float64 `json:"request_queue_size"`

	// JVM（不适用于集群汇总，保留字段）
	HeapMemoryUsed float64 `json:"heap_memory_used"`
	HeapMemoryMax  float64 `json:"heap_memory_max"`
	GCTimeSeconds  float64 `json:"gc_time_seconds"`
	GCCount        float64 `json:"gc_count"`

	// Broker 数量
	BrokerCount int `json:"broker_count"`
}

// BrokerMetricDetail 单个 Broker 的指标详情
type BrokerMetricDetail struct {
	BrokerID   int            `json:"broker_id"`
	BrokerHost string         `json:"broker_host"`
	Metrics    *BrokerMetrics `json:"metrics"`
}

// JMXClient JMX Exporter HTTP 客户端
type JMXClient struct {
	baseURL    string
	httpClient *http.Client
}

// NewJMXClient 创建 JMX 客户端
func NewJMXClient(url string) *JMXClient {
	return &JMXClient{
		baseURL: url,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// ValidateJMXExporterURL 校验 JMX Exporter URL（Task 15.2 / REQ-B4）。
// 仅接受 http/https scheme、必须带 host，拒绝其他 scheme（file/gopher/jmx:// 等）防 SSRF。
func ValidateJMXExporterURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return fmt.Errorf("jmx exporter url is empty")
	}
	u, err := neturl.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid jmx exporter url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("unsupported jmx exporter url scheme %q (only http/https allowed)", u.Scheme)
	}
	if u.Host == "" {
		return fmt.Errorf("jmx exporter url missing host")
	}
	return nil
}

// sanitizeJMXURL 去除 URL 中的 userinfo 凭据，用于错误与日志输出（Task 15.2）。
func sanitizeJMXURL(raw string) string {
	u, err := neturl.Parse(raw)
	if err != nil || u.User == nil {
		return raw
	}
	u.User = nil
	return u.String()
}

// FetchMetrics 获取所有指标
func (c *JMXClient) FetchMetrics(ctx context.Context) ([]JMXMetric, error) {
	if err := ValidateJMXExporterURL(c.baseURL); err != nil {
		return nil, err
	}

	// 确保 URL 以 /metrics 结尾
	metricsURL := c.baseURL
	if !strings.HasSuffix(metricsURL, "/metrics") {
		metricsURL = strings.TrimSuffix(metricsURL, "/") + "/metrics"
	}

	req, err := http.NewRequestWithContext(ctx, "GET", metricsURL, nil)
	if err != nil {
		return nil, fmt.Errorf("create request failed: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch metrics failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status code: %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 10*1024*1024)) // 限制 10MB
	if err != nil {
		return nil, fmt.Errorf("read response body failed: %w", err)
	}

	return parsePrometheusMetrics(string(body)), nil
}

// ParseJMXExporterURLs 解析 JMX Exporter URL 列表（逗号分隔）
func ParseJMXExporterURLs(urls string) []string {
	if urls == "" {
		return nil
	}
	parts := strings.Split(urls, ",")
	var result []string
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

// MultiJMXClient 多 Broker JMX 客户端
type MultiJMXClient struct {
	urls       []string
	httpClient *http.Client
}

// NewMultiJMXClient 创建多 Broker JMX 客户端
func NewMultiJMXClient(urls []string) *MultiJMXClient {
	return &MultiJMXClient{
		urls: urls,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// FetchAllBrokerMetrics 并行获取所有 Broker 的指标
func (m *MultiJMXClient) FetchAllBrokerMetrics(ctx context.Context) ([]BrokerMetricDetail, error) {
	if len(m.urls) == 0 {
		return nil, fmt.Errorf("no jmx exporter urls configured")
	}

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		result []BrokerMetricDetail
		errors []error
	)

	for i, url := range m.urls {
		wg.Add(1)
		go func(index int, jmxURL string) {
			defer wg.Done()

			client := NewJMXClient(jmxURL)
			metrics, err := client.GetBrokerMetrics(ctx)
			if err != nil {
				mu.Lock()
				errors = append(errors, fmt.Errorf("broker %d (%s): %w", index, sanitizeJMXURL(jmxURL), err))
				mu.Unlock()
				return
			}

			// 从 URL 中提取 host 作为标识
			host := extractHostFromURL(jmxURL)

			mu.Lock()
			result = append(result, BrokerMetricDetail{
				BrokerID:   index + 1,
				BrokerHost: host,
				Metrics:    metrics,
			})
			mu.Unlock()
		}(i, url)
	}

	wg.Wait()

	// 如果全部失败，返回错误
	if len(result) == 0 && len(errors) > 0 {
		return nil, fmt.Errorf("all jmx exporters failed: %v", errors)
	}

	return result, nil
}

// GetAggregatedMetrics 获取聚合后的集群级别指标
func (m *MultiJMXClient) GetAggregatedMetrics(ctx context.Context) (*BrokerMetrics, error) {
	details, err := m.FetchAllBrokerMetrics(ctx)
	if err != nil {
		return nil, err
	}

	if len(details) == 0 {
		return nil, fmt.Errorf("no broker metrics available")
	}

	aggregated := &BrokerMetrics{
		BrokerCount: len(details),
	}

	for _, detail := range details {
		if detail.Metrics == nil {
			continue
		}

		// 吞吐量：累加所有 Broker
		aggregated.MessagesInPerSec += detail.Metrics.MessagesInPerSec
		aggregated.BytesInPerSec += detail.Metrics.BytesInPerSec
		aggregated.BytesOutPerSec += detail.Metrics.BytesOutPerSec
		aggregated.TotalProduceRequestsPerSec += detail.Metrics.TotalProduceRequestsPerSec
		aggregated.TotalFetchRequestsPerSec += detail.Metrics.TotalFetchRequestsPerSec
		aggregated.RequestQueueSize += detail.Metrics.RequestQueueSize

		// Controller 指标：取第一个有效值（集群级别只有一个 Active Controller）
		if aggregated.ActiveControllerCount == 0 && detail.Metrics.ActiveControllerCount > 0 {
			aggregated.ActiveControllerCount = detail.Metrics.ActiveControllerCount
		}
		if aggregated.OfflinePartitionsCount == 0 {
			aggregated.OfflinePartitionsCount = detail.Metrics.OfflinePartitionsCount
		}
		if aggregated.UnderReplicatedPartitions == 0 {
			aggregated.UnderReplicatedPartitions = detail.Metrics.UnderReplicatedPartitions
		}
	}

	return aggregated, nil
}

// extractHostFromURL 从 URL 中提取 host
func extractHostFromURL(urlStr string) string {
	// 简单提取：去掉 http:// 前缀和端口
	urlStr = strings.TrimPrefix(urlStr, "http://")
	urlStr = strings.TrimPrefix(urlStr, "https://")
	if idx := strings.Index(urlStr, ":"); idx > 0 {
		return urlStr[:idx]
	}
	if idx := strings.Index(urlStr, "/"); idx > 0 {
		return urlStr[:idx]
	}
	return urlStr
}

// parsePrometheusMetrics 解析 Prometheus 格式的 metrics
func parsePrometheusMetrics(data string) []JMXMetric {
	var metrics []JMXMetric
	lines := strings.Split(data, "\n")

	// 匹配 Prometheus 格式: metric_name{label1="value1",label2="value2"} value
	// 使用预编译的包级正则
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#") || line == "" {
			continue
		}

		matches := promMetricPattern.FindStringSubmatch(line)
		if len(matches) != 4 {
			continue
		}

		name := matches[1]
		labelsStr := matches[2]
		valueStr := matches[3]

		// 处理特殊值
		var value float64
		switch valueStr {
		case "NaN":
			value = 0
		case "+Inf":
			value = float64(1e308)
		case "-Inf":
			value = float64(-1e308)
		default:
			var err error
			value, err = strconv.ParseFloat(valueStr, 64)
			if err != nil {
				continue
			}
		}

		labels := parseLabels(labelsStr)

		metrics = append(metrics, JMXMetric{
			Name:   name,
			Value:  value,
			Labels: labels,
		})
	}

	return metrics
}

// parseLabels 解析标签
func parseLabels(labelsStr string) map[string]string {
	labels := make(map[string]string)
	if labelsStr == "" {
		return labels
	}

	// 去掉外层花括号
	labelsStr = strings.Trim(labelsStr, "{}")
	if labelsStr == "" {
		return labels
	}

	// 分割标签
	parts := strings.Split(labelsStr, ",")
	for _, part := range parts {
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			continue
		}
		key := strings.TrimSpace(kv[0])
		value := strings.Trim(kv[1], `"`)
		labels[key] = value
	}

	return labels
}

// GetBrokerMetrics 获取 Broker 关键指标汇总。
//
// 聚合语义以 internal/collector/mappings.go 的指标分类为准（REQ-C1）：
//   - counter/_total 类（dualNameMappings/brokerTopicMappings 中带 _total 的流量与
//     请求计数，及 ISR 增缩等 rate 源）：JMX Exporter 对 BrokerTopicMetrics 按 topic
//     输出多条序列，跨序列求和得到 Broker 级总量；
//   - gauge 类（副本/Controller/请求队列/JVM，含 area/pool/gc 标签序列）：不做跨序列
//     求和（gauge 求和会改变语义），按序列 label 排序后取第一条，保证多序列时结果
//     确定（此前取 map 遍历首条，结果随 map 顺序随机）。
func (c *JMXClient) GetBrokerMetrics(ctx context.Context) (*BrokerMetrics, error) {
	metrics, err := c.FetchMetrics(ctx)
	if err != nil {
		return nil, err
	}

	result := &BrokerMetrics{}
	metricMap := make(map[string][]JMXMetric) // name -> 同名全部序列（保持采集顺序）
	for _, m := range metrics {
		metricMap[m.Name] = append(metricMap[m.Name], m)
	}

	// 吞吐量：counter/_total 类 rate 源，按 topic 多序列求和
	result.MessagesInPerSec = sumMetricSamples(lookupMetricSamples(metricMap,
		"kafka_server_brokertopicmetrics_messagesin_total", "kafka_server_BrokerTopicMetrics_MessagesInPersec"))
	result.BytesInPerSec = sumMetricSamples(lookupMetricSamples(metricMap,
		"kafka_server_brokertopicmetrics_bytesin_total", "kafka_server_BrokerTopicMetrics_BytesInPersec"))
	result.BytesOutPerSec = sumMetricSamples(lookupMetricSamples(metricMap,
		"kafka_server_brokertopicmetrics_bytesout_total", "kafka_server_BrokerTopicMetrics_BytesOutPersec"))

	// 副本状态：UnderReplicatedPartitions 为 gauge（dualNameMappings 无 _total）；
	// ISR 增缩 rate 源对应的 counter（*_total）在 mappings.go brokerTopicMappings 中分类为计数，rate 源同样求和
	result.UnderReplicatedPartitions = gaugeMetricSample(lookupMetricSamples(metricMap,
		"kafka_server_replicamanager_underreplicatedpartitions", "kafka_server_ReplicaManager_UnderReplicatedPartitions"))
	result.ISRShrinksPerSec = sumMetricSamples(lookupMetricSamples(metricMap,
		"kafka_server_replicamanager_isrshrinkspersec", "kafka_server_ReplicaManager_IsrShrinksPerSec"))
	result.ISRExpandsPerSec = sumMetricSamples(lookupMetricSamples(metricMap,
		"kafka_server_replicamanager_isrexpandspersec", "kafka_server_ReplicaManager_IsrExpandsPerSec"))

	// Controller：gauge（集群只有一个 Active Controller）
	result.ActiveControllerCount = gaugeMetricSample(lookupMetricSamples(metricMap,
		"kafka_controller_kafkacontroller_activecontrollercount", "kafka_controller_KafkaController_ActiveControllerCount"))
	result.OfflinePartitionsCount = gaugeMetricSample(lookupMetricSamples(metricMap,
		"kafka_controller_kafkacontroller_offlinepartitionscount", "kafka_controller_KafkaController_OfflinePartitionsCount"))

	// 请求：_total 计数求和；RequestQueueSize 为 gauge（directMappings）
	result.TotalProduceRequestsPerSec = sumMetricSamples(lookupMetricSamples(metricMap,
		"kafka_server_brokertopicmetrics_totalproducerequests_total", "kafka_server_BrokerTopicMetrics_TotalProduceRequestsPersec"))
	result.TotalFetchRequestsPerSec = sumMetricSamples(lookupMetricSamples(metricMap,
		"kafka_server_brokertopicmetrics_totalfetchrequests_total", "kafka_server_BrokerTopicMetrics_TotalFetchRequestsPersec"))
	result.RequestQueueSize = gaugeMetricSample(lookupMetricSamples(metricMap,
		"kafka_network_requestchannel_requestqueuesize", "kafka_network_RequestChannel_RequestQueueSize"))

	// JVM：area/pool/gc 标签多序列，gauge 语义保留取值（mappings.go gc/pool 为独立标签
	// 分类，非 counter 类），排序后取首条消除 map 顺序不确定性
	result.HeapMemoryUsed = gaugeMetricSample(lookupMetricSamples(metricMap, "jvm_memory_bytes_used"))
	result.HeapMemoryMax = gaugeMetricSample(lookupMetricSamples(metricMap, "jvm_memory_bytes_max"))
	result.GCTimeSeconds = gaugeMetricSample(lookupMetricSamples(metricMap, "jvm_gc_collection_seconds_sum"))
	result.GCCount = gaugeMetricSample(lookupMetricSamples(metricMap, "jvm_gc_collection_seconds_count"))

	return result, nil
}

// lookupMetricSamples 返回候选指标名（按优先级）中第一个存在序列的全部样本。
// 双名称兼容（mappings.go dualNameMappings 新旧名）：新旧名同时存在时只取优先级
// 最高的名字，避免同名指标被重复计算。
func lookupMetricSamples(metricMap map[string][]JMXMetric, names ...string) []JMXMetric {
	for _, name := range names {
		if samples, ok := metricMap[name]; ok && len(samples) > 0 {
			return samples
		}
	}
	return nil
}

// sumMetricSamples 对同一指标名的全部序列求和（浮点累加）。
// 用于 counter/_total 类指标：JMX Exporter 按 topic 等标签输出多条序列，
// Broker 级总量等于各序列之和。
func sumMetricSamples(samples []JMXMetric) float64 {
	var total float64
	for _, s := range samples {
		total += s.Value
	}
	return total
}

// gaugeMetricSample 返回 gauge 类指标在多序列下的确定值：
// 按序列 label（key=value 升序拼接）排序后取第一条。
// 此前实现取 map 遍历到的第一条，多序列时结果随 map 顺序随机；
// 排序后消除不确定性，但不做跨序列求和（gauge 求和会改变语义）。
func gaugeMetricSample(samples []JMXMetric) float64 {
	if len(samples) == 0 {
		return 0
	}
	sorted := make([]JMXMetric, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool {
		return formatSampleLabels(sorted[i].Labels) < formatSampleLabels(sorted[j].Labels)
	})
	return sorted[0].Value
}

// formatSampleLabels 将序列 labels 规范化为确定性字符串（key=value 按 key 升序拼接），
// 用于 gauge 序列的排序比较。
func formatSampleLabels(labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(labels[k])
		b.WriteByte(';')
	}
	return b.String()
}

// BrokerRawMetrics 单个 Broker 的原始 JMX 指标集合
type BrokerRawMetrics struct {
	BrokerID   int
	BrokerHost string
	Metrics    []JMXMetric
}

// FetchAllBrokerRawMetrics 并行获取所有 Broker 的原始指标
func (m *MultiJMXClient) FetchAllBrokerRawMetrics(ctx context.Context) ([]BrokerRawMetrics, error) {
	if len(m.urls) == 0 {
		return nil, fmt.Errorf("no jmx exporter urls configured")
	}

	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		result []BrokerRawMetrics
	)

	for i, url := range m.urls {
		wg.Add(1)
		go func(index int, jmxURL string) {
			defer wg.Done()

			client := NewJMXClient(jmxURL)
			metrics, err := client.FetchMetrics(ctx)
			if err != nil {
				return
			}

			host := extractHostFromURL(jmxURL)

			mu.Lock()
			result = append(result, BrokerRawMetrics{
				BrokerID:   index + 1,
				BrokerHost: host,
				Metrics:    metrics,
			})
			mu.Unlock()
		}(i, url)
	}

	wg.Wait()

	if len(result) == 0 {
		return nil, fmt.Errorf("all jmx exporters failed")
	}

	return result, nil
}

// HealthCheck 检查 JMX Exporter 是否可用
func (c *JMXClient) HealthCheck(ctx context.Context) error {
	if err := ValidateJMXExporterURL(c.baseURL); err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, "GET", c.baseURL, nil)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("status code: %d", resp.StatusCode)
	}

	return nil
}
