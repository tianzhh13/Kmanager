package monitor

import (
	"errors"
	"testing"

	"github.com/IBM/sarama"
)

var errStubLagSeconds = errors.New("lag seconds unavailable")

// stubLagSeconds 构造可注入的 lagSecondsFunc
func stubLagSeconds(seconds int64, err error) lagSecondsFunc {
	return func(string, int32, int64, int64) (int64, error) { return seconds, err }
}

func findTopicLag(info *ConsumerGroupInfo, topic string) *TopicLagInfo {
	for i := range info.Topics {
		if info.Topics[i].Topic == topic {
			return &info.Topics[i]
		}
	}
	return nil
}

// REQ-A1 / design §4.1：end-offset 拉取失败的分区必须跳过 lag 序列
// （不得以 end=0 钳出 lag=0 伪装序列），组级 lag_available=false，
// 成功分区数据不受影响。
func TestBuildConsumerGroupInfosSkipsPartitionsWithFailedEndOffset(t *testing.T) {
	descs := []*sarama.GroupDescription{
		{GroupId: "g1", State: "Stable", ErrorCode: 0, Members: map[string]*sarama.GroupMemberDescription{"m1": nil}},
	}
	// 组 offsets 拉取成功：orders 两分区均有已提交 offset
	groupOffsets := map[string]map[string]map[int32]int64{
		"g1": {"orders": {0: 100, 1: 50}},
	}
	// end-offset 拉取：分区 0 成功（150），分区 1 失败（结果 map 缺失）
	endOffsets := map[string]map[int32]int64{"orders": {0: 150}}
	oldestOffsets := map[string]map[int32]int64{"orders": {0: 0, 1: 0}}

	failuresBefore := FailureStats().EndOffsetFetchFailures()
	infos := buildConsumerGroupInfos(descs, groupOffsets, endOffsets, oldestOffsets, stubLagSeconds(-1, nil))
	failuresAfter := FailureStats().EndOffsetFetchFailures()

	if len(infos) != 1 {
		t.Fatalf("infos len = %d, want 1", len(infos))
	}
	info := infos[0]

	if info.LagAvailable {
		t.Fatal("lag_available = true, want false when an end-offset fetch failed")
	}
	if failuresAfter != failuresBefore+1 {
		t.Fatalf("EndOffsetFetchFailures delta = %d, want 1", failuresAfter-failuresBefore)
	}

	topicLag := findTopicLag(info, "orders")
	if topicLag == nil {
		t.Fatal("successful topic missing from topics")
	}
	if len(topicLag.Partitions) != 1 {
		t.Fatalf("partitions len = %d, want 1 (failed partition must produce no series)", len(topicLag.Partitions))
	}
	part := topicLag.Partitions[0]
	if part.Partition != 0 {
		t.Fatalf("partition = %d, want 0 (failed partition 1 must be skipped)", part.Partition)
	}
	if part.Lag != 50 || part.EndOffset != 150 || part.CurrentOffset != 100 {
		t.Fatalf("successful partition data = %+v, want lag=50 end=150 current=100", part)
	}
	if info.TotalLag != 50 {
		t.Fatalf("total_lag = %d, want 50 (no lag=0 contribution from failed partition)", info.TotalLag)
	}
}

// 全部分区 end-offset 成功 → lag_available=true；真实成功数据的负 lag 钳 0 保留。
func TestBuildConsumerGroupInfosAllSuccessKeepsLagAvailableAndClamp(t *testing.T) {
	descs := []*sarama.GroupDescription{{GroupId: "g1", State: "Stable", ErrorCode: 0}}
	groupOffsets := map[string]map[string]map[int32]int64{
		"g1": {"orders": {0: 100}},
	}
	endOffsets := map[string]map[int32]int64{"orders": {0: 80}} // 真实数据 end < current

	infos := buildConsumerGroupInfos(descs, groupOffsets, endOffsets, nil, stubLagSeconds(-1, nil))
	if len(infos) != 1 {
		t.Fatalf("infos len = %d, want 1", len(infos))
	}
	info := infos[0]
	if !info.LagAvailable {
		t.Fatal("lag_available = false, want true when all offsets fetched successfully")
	}
	topicLag := findTopicLag(info, "orders")
	if topicLag == nil || len(topicLag.Partitions) != 1 {
		t.Fatal("real successful partition must keep its lag series (clamp preserved)")
	}
	if got := topicLag.Partitions[0].Lag; got != 0 {
		t.Fatalf("real data negative lag = %d, want clamped 0", got)
	}

	// 全部成功且 lag>0 时 LagSeconds 正常计算
	endOffsets2 := map[string]map[int32]int64{"orders": {0: 150}}
	infos2 := buildConsumerGroupInfos(descs, groupOffsets, endOffsets2, map[string]map[int32]int64{"orders": {0: 0}}, stubLagSeconds(42, nil))
	if got := infos2[0].Topics[0].Partitions[0].LagSeconds; got != 42 {
		t.Fatalf("lag_seconds = %d, want 42", got)
	}

	// lagSeconds 计算失败不影响可用性（lag_seconds=-1，序列本就不写）
	infos3 := buildConsumerGroupInfos(descs, groupOffsets, endOffsets2, map[string]map[int32]int64{"orders": {0: 0}}, stubLagSeconds(0, errStubLagSeconds))
	if got := infos3[0].Topics[0].Partitions[0].LagSeconds; got != -1 {
		t.Fatalf("lag_seconds on calc failure = %d, want -1", got)
	}
	if !infos3[0].LagAvailable {
		t.Fatal("lag_available must stay true when only lag-seconds calc failed")
	}
}

// 组级元数据失败（组 offsets 拉取失败）：保留组条目、不产出任何 lag 序列、
// lag_available=false 并记组级失败计数（design §4.1）。
func TestBuildConsumerGroupInfosSkipsGroupWhenOffsetsFetchFailed(t *testing.T) {
	descs := []*sarama.GroupDescription{
		{GroupId: "ok-group", State: "Stable", ErrorCode: 0},
		{GroupId: "broken-group", State: "", ErrorCode: 0}, // offsets 拉取失败 → groupOffsets 无条目
	}
	groupOffsets := map[string]map[string]map[int32]int64{
		"ok-group": {"orders": {0: 10}},
	}
	endOffsets := map[string]map[int32]int64{"orders": {0: 30}}

	failuresBefore := FailureStats().GroupMetaFailures()
	infos := buildConsumerGroupInfos(descs, groupOffsets, endOffsets, nil, stubLagSeconds(-1, nil))
	failuresAfter := FailureStats().GroupMetaFailures()

	if len(infos) != 2 {
		t.Fatalf("infos len = %d, want 2 (failed group stays present for lag_up=0)", len(infos))
	}
	var broken *ConsumerGroupInfo
	for _, info := range infos {
		if info.GroupID == "broken-group" {
			broken = info
		}
	}
	if broken == nil {
		t.Fatal("failed group missing from result")
	}
	if broken.LagAvailable {
		t.Fatal("lag_available = true, want false for group offsets fetch failure")
	}
	if len(broken.Topics) != 0 {
		t.Fatalf("failed group topics len = %d, want 0 (no lag series)", len(broken.Topics))
	}
	if failuresAfter != failuresBefore+1 {
		t.Fatalf("GroupMetaFailures delta = %d, want 1", failuresAfter-failuresBefore)
	}

	// 描述失败（ErrorCode != 0）的组：跳过全部 lag 序列并计数
	descs2 := []*sarama.GroupDescription{{GroupId: "desc-failed", ErrorCode: 37}}
	failuresBefore2 := FailureStats().GroupMetaFailures()
	infos2 := buildConsumerGroupInfos(descs2, nil, nil, nil, stubLagSeconds(-1, nil))
	if failuresAfter2 := FailureStats().GroupMetaFailures(); failuresAfter2 != failuresBefore2+1 {
		t.Fatalf("GroupMetaFailures delta = %d, want 1 for describe failure", failuresAfter2-failuresBefore2)
	}
	if len(infos2) != 0 {
		t.Fatalf("describe-failed group must be dropped, got %d infos", len(infos2))
	}
}
