package collector

import (
	"context"
	"errors"
	"testing"

	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/service/monitor"
	"kafka-management-platform/pkg/kafka"
	"kafka-management-platform/pkg/victoriametrics"
)

// adminUnavailableRepo 让 monitor 服务的 AdminClient 建连失败（getAdminClient 直接报错），
// 用于模拟分区 current/end offset 拉取整体失败。
type adminUnavailableRepo struct{}

func (r *adminUnavailableRepo) Create(context.Context, *models.Cluster) error { return nil }
func (r *adminUnavailableRepo) Update(context.Context, *models.Cluster) error { return nil }
func (r *adminUnavailableRepo) Delete(context.Context, int64) error           { return nil }
func (r *adminUnavailableRepo) FindByID(context.Context, int64) (*models.Cluster, error) {
	return nil, errors.New("admin client unavailable (injected)")
}
func (r *adminUnavailableRepo) FindByName(context.Context, string) (*models.Cluster, error) {
	return nil, errors.New("admin client unavailable (injected)")
}
func (r *adminUnavailableRepo) List(context.Context, int, int) ([]*models.Cluster, int64, error) {
	return nil, 0, nil
}
func (r *adminUnavailableRepo) ListByUser(context.Context, int64, models.UserRole, int, int) ([]*models.Cluster, int64, error) {
	return nil, 0, nil
}

func findMetrics(metrics []victoriametrics.Metric, name string, match func(map[string]string) bool) []*victoriametrics.Metric {
	var found []*victoriametrics.Metric
	for i := range metrics {
		m := &metrics[i]
		if m.Name == name && (match == nil || match(m.Labels)) {
			found = append(found, m)
		}
	}
	return found
}

func groupMatch(group string) func(map[string]string) bool {
	return func(labels map[string]string) bool { return labels["consumergroup"] == group }
}

// REQ-A2 / design §4.1：分区 current/end offset 拉取失败时，必须跳过
// kafka_topic_partition_current_offset / kafka_topic_partition_oldest_offset
// 两条序列写入（不以 0 值伪装），并将跳过条数计入失败计数与日志。
func TestCollectAdminMetricsSkipsOffsetSeriesWhenFetchFails(t *testing.T) {
	cluster := &models.Cluster{ClusterID: 11, ClusterName: "test-cluster"}
	metrics := &monitor.ClusterMetricsResponse{ClusterID: 11}
	partitionDetails := []kafka.TopicPartitionInfo{
		{Topic: "orders", Partition: 0, Leader: 1},
		{Topic: "orders", Partition: 1, Leader: 1},
	}

	skipsBefore := monitor.FailureStats().PartitionOffsetSkips()
	m, _ := (&Collector{monitorSvc: monitor.NewService(&adminUnavailableRepo{}, nil, nil, "")}).
		collectAdminMetrics(context.Background(), cluster, partitionDetails, metrics, nil)
	skipsAfter := monitor.FailureStats().PartitionOffsetSkips()

	if got := findMetrics(m, "kafka_topic_partition_current_offset", nil); len(got) != 0 {
		t.Fatalf("failed offset fetch must not write current_offset series, got %d", len(got))
	}
	if got := findMetrics(m, "kafka_topic_partition_oldest_offset", nil); len(got) != 0 {
		t.Fatalf("failed offset fetch must not write oldest_offset series, got %d", len(got))
	}
	if delta := skipsAfter - skipsBefore; delta != 4 {
		t.Fatalf("PartitionOffsetSkips delta = %d, want 4 (2 partitions x 2 series)", delta)
	}
}

// 分区级部分失败：成功分区照常写出真实 offset，失败分区不产出 0 值序列。
func TestAppendPartitionOffsetSeriesPartialFailure(t *testing.T) {
	labels := map[string]string{"cluster_id": "11", "topic": "orders", "partition": "0"}
	labelsFailed := map[string]string{"cluster_id": "11", "topic": "orders", "partition": "1"}
	endOffsets := map[string]map[int32]int64{"orders": {0: 900}} // 分区 1 缺失=失败
	startOffsets := map[string]map[int32]int64{"orders": {0: 10}}

	var m []victoriametrics.Metric
	var skipped int
	m, skipped = appendPartitionOffsetSeries(m, labels, endOffsets, startOffsets, "orders", 0)
	if skipped != 0 {
		t.Fatalf("skipped = %d, want 0 for fully successful partition", skipped)
	}
	m, skipped = appendPartitionOffsetSeries(m, labelsFailed, endOffsets, startOffsets, "orders", 1)
	if skipped != 2 {
		t.Fatalf("skipped = %d, want 2 for fully failed partition", skipped)
	}

	if got := findMetrics(m, "kafka_topic_partition_current_offset", nil); len(got) != 1 || got[0].Value != 900 {
		t.Fatalf("successful partition current_offset series wrong: %+v", got)
	}
	if got := findMetrics(m, "kafka_topic_partition_oldest_offset", nil); len(got) != 1 || got[0].Value != 10 {
		t.Fatalf("successful partition oldest_offset series wrong: %+v", got)
	}
	if got := findMetrics(m, "kafka_topic_partition_current_offset", func(l map[string]string) bool { return l["partition"] == "1" }); len(got) != 0 {
		t.Fatalf("failed partition must not produce 0-value offset series, got %+v", got)
	}
}

// REQ-A1 / Task 7.1：每组写 kafka_consumer_group_lag_up{cluster_id,consumergroup}=1/0；
// 失败组（lag_available=false）不得产出 lag 伪装序列。
func TestCollectAdminMetricsWritesConsumerGroupLagUp(t *testing.T) {
	cluster := &models.Cluster{ClusterID: 11, ClusterName: "test-cluster"}
	metrics := &monitor.ClusterMetricsResponse{
		ClusterID: 11,
		ConsumerGroups: []*monitor.ConsumerGroupInfo{
			{
				GroupID: "ok-group", State: "Stable", Members: 2, TotalLag: 50, LagAvailable: true,
				Topics: []monitor.TopicLagInfo{{
					Topic: "orders",
					Partitions: []monitor.PartitionLagInfo{
						{Partition: 0, CurrentOffset: 100, EndOffset: 150, Lag: 50, LagSeconds: -1},
					},
				}},
			},
			{GroupID: "broken-group", State: "", Members: 0, LagAvailable: false},
		},
	}

	m, _ := (&Collector{monitorSvc: monitor.NewService(&adminUnavailableRepo{}, nil, nil, "")}).
		collectAdminMetrics(context.Background(), cluster, nil, metrics, nil)

	upOK := findMetrics(m, "kafka_consumer_group_lag_up", groupMatch("ok-group"))
	if len(upOK) != 1 || upOK[0].Value != 1 {
		t.Fatalf("ok-group lag_up series = %+v, want single series value 1", upOK)
	}
	if upOK[0].Labels["cluster_id"] != "11" {
		t.Fatalf("lag_up labels = %+v, want cluster_id=11", upOK[0].Labels)
	}
	upBroken := findMetrics(m, "kafka_consumer_group_lag_up", groupMatch("broken-group"))
	if len(upBroken) != 1 || upBroken[0].Value != 0 {
		t.Fatalf("broken-group lag_up series = %+v, want single series value 0", upBroken)
	}

	if got := findMetrics(m, "kafka_consumergroup_lag", groupMatch("ok-group")); len(got) != 1 || got[0].Value != 50 {
		t.Fatalf("ok-group lag series = %+v, want single partition lag 50", got)
	}
	if got := findMetrics(m, "kafka_consumergroup_lag", groupMatch("broken-group")); len(got) != 0 {
		t.Fatalf("failed group must not produce lag series, got %+v", got)
	}
	if got := findMetrics(m, "kafka_consumergroup_members", groupMatch("ok-group")); len(got) != 1 || got[0].Value != 2 {
		t.Fatalf("ok-group members series = %+v, want value 2", got)
	}
}
