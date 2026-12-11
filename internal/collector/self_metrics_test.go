package collector

import (
	"testing"
	"time"

	platformmetrics "kafka-management-platform/internal/metrics"
)

// TestRecordSelfMetricsUpdatesSnapshot Task 12.3：每轮采集后自指标快照更新且计数单调增长。
// （VM disabled 路径：仅进程内注册表可观测；BuildSelfMetrics/写入分支由 metrics 包测试覆盖。）
func TestRecordSelfMetricsUpdatesSnapshot(t *testing.T) {
	c := &Collector{}

	seriesBefore := counterValue(platformmetrics.CollectorSeriesWritten)

	c.recordSelfMetrics(1500*time.Millisecond, 42, false, 3)

	if got := platformmetrics.CollectorRoundDuration.With(nil); got.Value() != 1.5 {
		t.Fatalf("round duration gauge = %v, want 1.5", got.Value())
	}
	if delta := counterValue(platformmetrics.CollectorSeriesWritten) - seriesBefore; delta != 42 {
		t.Fatalf("series_written delta = %v, want 42", delta)
	}
	// lag_fetch_failed / vm_write_failed 增量
	lagBefore := counterValue(platformmetrics.CollectorLagFetchFailed)
	failBefore := counterValue(platformmetrics.CollectorVMWriteFailed)
	c.recordSelfMetrics(time.Second, 0, true, 5)
	if d := counterValue(platformmetrics.CollectorLagFetchFailed) - lagBefore; d != 5 {
		t.Fatalf("lag_fetch_failed delta = %v, want 5", d)
	}
	if d := counterValue(platformmetrics.CollectorVMWriteFailed) - failBefore; d != 1 {
		t.Fatalf("vm_write_failed delta = %v, want 1", d)
	}
}

// counterValue 读取无附加标签序列的当前值（句柄幂等复用同一条序列）。
func counterValue(c *platformmetrics.Counter) float64 {
	return c.With(nil).Value()
}
