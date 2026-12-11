package monitor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// multiTopicJMXBody 构造模拟 JMX Exporter 输出：同一指标名按 topic 输出多条序列，
// 以及带 area/gc 标签的多序列 JVM gauge（REQ-C1 聚合语义用例）。
func multiTopicJMXBody() string {
	lines := []string{
		`kafka_server_brokertopicmetrics_messagesin_total{topic="orders"} 120.5`,
		`kafka_server_brokertopicmetrics_messagesin_total{topic="payments"} 79.5`,
		`kafka_server_brokertopicmetrics_messagesin_total{topic="users"} 30`,
		`kafka_server_brokertopicmetrics_bytesin_total{topic="orders"} 1000`,
		`kafka_server_brokertopicmetrics_bytesin_total{topic="payments"} 500`,
		`kafka_server_brokertopicmetrics_bytesout_total{topic="orders"} 2000`,
		`kafka_server_brokertopicmetrics_bytesout_total{topic="payments"} 3000`,
		`kafka_server_brokertopicmetrics_totalproducerequests_total{topic="orders"} 10`,
		`kafka_server_brokertopicmetrics_totalproducerequests_total{topic="payments"} 5`,
		`kafka_server_brokertopicmetrics_totalfetchrequests_total{topic="orders"} 7`,
		`kafka_server_brokertopicmetrics_totalfetchrequests_total{topic="payments"} 3`,
		`kafka_server_replicamanager_underreplicatedpartitions 2`,
		`kafka_server_replicamanager_isrshrinkspersec 0.25`,
		`kafka_server_replicamanager_isrexpandspersec 0.75`,
		`kafka_controller_kafkacontroller_activecontrollercount 1`,
		`kafka_controller_kafkacontroller_offlinepartitionscount 0`,
		`kafka_network_requestchannel_requestqueuesize 4`,
		`jvm_memory_bytes_used{area="heap",id="PS Eden Space"} 100`,
		`jvm_memory_bytes_used{area="heap",id="PS Old Gen"} 300`,
		`jvm_memory_bytes_max{area="heap",id="PS Old Gen"} 1024`,
		`jvm_gc_collection_seconds_sum{gc="PS MarkSweep"} 1.5`,
		`jvm_gc_collection_seconds_sum{gc="PS Scavenge"} 2.5`,
		`jvm_gc_collection_seconds_count{gc="PS MarkSweep"} 3`,
		`jvm_gc_collection_seconds_count{gc="PS Scavenge"} 9`,
	}
	return strings.Join(lines, "\n") + "\n"
}

func newJMXTestServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server
}

func reverseLines(body string) string {
	lines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	for i, j := 0, len(lines)-1; i < j; i, j = i+1, j-1 {
		lines[i], lines[j] = lines[j], lines[i]
	}
	return strings.Join(lines, "\n") + "\n"
}

// counter/_total 类指标跨 topic 序列求和；gauge 类指标多序列下确定取值（REQ-C1）。
func TestGetBrokerMetricsAggregatesCounterAndGaugeSemantics(t *testing.T) {
	server := newJMXTestServer(t, multiTopicJMXBody())

	metrics, err := NewJMXClient(server.URL).GetBrokerMetrics(context.Background())
	if err != nil {
		t.Fatalf("GetBrokerMetrics returned error: %v", err)
	}

	// counter/_total 类（mappings.go dualNameMappings/brokerTopicMappings 中带 _total
	// 的流量与请求计数及其 rate 源）：跨 topic 序列求和
	if metrics.MessagesInPerSec != 230 {
		t.Fatalf("MessagesInPerSec = %v, want 230 (sum over topic series)", metrics.MessagesInPerSec)
	}
	if metrics.BytesInPerSec != 1500 {
		t.Fatalf("BytesInPerSec = %v, want 1500", metrics.BytesInPerSec)
	}
	if metrics.BytesOutPerSec != 5000 {
		t.Fatalf("BytesOutPerSec = %v, want 5000", metrics.BytesOutPerSec)
	}
	if metrics.TotalProduceRequestsPerSec != 15 {
		t.Fatalf("TotalProduceRequestsPerSec = %v, want 15", metrics.TotalProduceRequestsPerSec)
	}
	if metrics.TotalFetchRequestsPerSec != 10 {
		t.Fatalf("TotalFetchRequestsPerSec = %v, want 10", metrics.TotalFetchRequestsPerSec)
	}
	if metrics.ISRShrinksPerSec != 0.25 {
		t.Fatalf("ISRShrinksPerSec = %v, want 0.25", metrics.ISRShrinksPerSec)
	}
	if metrics.ISRExpandsPerSec != 0.75 {
		t.Fatalf("ISRExpandsPerSec = %v, want 0.75", metrics.ISRExpandsPerSec)
	}

	// gauge 类（副本/Controller/请求队列/JVM）：排序取首条，确定性
	if metrics.UnderReplicatedPartitions != 2 {
		t.Fatalf("UnderReplicatedPartitions = %v, want 2", metrics.UnderReplicatedPartitions)
	}
	if metrics.ActiveControllerCount != 1 {
		t.Fatalf("ActiveControllerCount = %v, want 1", metrics.ActiveControllerCount)
	}
	if metrics.OfflinePartitionsCount != 0 {
		t.Fatalf("OfflinePartitionsCount = %v, want 0", metrics.OfflinePartitionsCount)
	}
	if metrics.RequestQueueSize != 4 {
		t.Fatalf("RequestQueueSize = %v, want 4", metrics.RequestQueueSize)
	}
	// jvm_memory_bytes_used 多条 area 序列：按 label 排序后首条为 id="PS Eden Space"（100）
	if metrics.HeapMemoryUsed != 100 {
		t.Fatalf("HeapMemoryUsed = %v, want 100 (first series by sorted labels)", metrics.HeapMemoryUsed)
	}
	if metrics.HeapMemoryMax != 1024 {
		t.Fatalf("HeapMemoryMax = %v, want 1024", metrics.HeapMemoryMax)
	}
	if metrics.GCTimeSeconds != 1.5 {
		t.Fatalf("GCTimeSeconds = %v, want 1.5 (gc=PS MarkSweep first by sorted labels)", metrics.GCTimeSeconds)
	}
	if metrics.GCCount != 3 {
		t.Fatalf("GCCount = %v, want 3", metrics.GCCount)
	}
}

// 序列输出顺序不同时聚合结果必须一致（REQ-C1 验收：多次请求结果一致）。
func TestGetBrokerMetricsDeterministicAcrossSeriesOrder(t *testing.T) {
	first := newJMXTestServer(t, multiTopicJMXBody())
	reversed := newJMXTestServer(t, reverseLines(multiTopicJMXBody()))

	a, err := NewJMXClient(first.URL).GetBrokerMetrics(context.Background())
	if err != nil {
		t.Fatalf("GetBrokerMetrics(first) returned error: %v", err)
	}
	b, err := NewJMXClient(reversed.URL).GetBrokerMetrics(context.Background())
	if err != nil {
		t.Fatalf("GetBrokerMetrics(reversed) returned error: %v", err)
	}

	if !reflect.DeepEqual(a, b) {
		t.Fatalf("aggregation not deterministic:\n first=%+v\nsecond=%+v", a, b)
	}
}

// 旧版 CamelCase 名（mappings.go dualNameMappings OldName）同样按 counter 求和。
func TestGetBrokerMetricsSumsLegacyDualNameSeries(t *testing.T) {
	body := strings.Join([]string{
		`kafka_server_BrokerTopicMetrics_MessagesInPersec{topic="a"} 5`,
		`kafka_server_BrokerTopicMetrics_MessagesInPersec{topic="b"} 7`,
	}, "\n") + "\n"
	server := newJMXTestServer(t, body)

	metrics, err := NewJMXClient(server.URL).GetBrokerMetrics(context.Background())
	if err != nil {
		t.Fatalf("GetBrokerMetrics returned error: %v", err)
	}
	if metrics.MessagesInPerSec != 12 {
		t.Fatalf("MessagesInPerSec = %v, want 12 (legacy name summed across topic series)", metrics.MessagesInPerSec)
	}
}

// 新旧名同时出现时只取优先名，避免重复计算。
func TestGetBrokerMetricsPrefersNewNameWhenBothPresent(t *testing.T) {
	body := strings.Join([]string{
		`kafka_server_brokertopicmetrics_messagesin_total{topic="a"} 5`,
		`kafka_server_BrokerTopicMetrics_MessagesInPersec{topic="a"} 100`,
	}, "\n") + "\n"
	server := newJMXTestServer(t, body)

	metrics, err := NewJMXClient(server.URL).GetBrokerMetrics(context.Background())
	if err != nil {
		t.Fatalf("GetBrokerMetrics returned error: %v", err)
	}
	if metrics.MessagesInPerSec != 5 {
		t.Fatalf("MessagesInPerSec = %v, want 5 (new name preferred, no double counting)", metrics.MessagesInPerSec)
	}
}
