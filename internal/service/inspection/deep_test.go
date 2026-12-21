package inspection

import (
	"encoding/json"
	"testing"
	"time"

	"kafka-management-platform/internal/models"
)

func itemByKey(t *testing.T, key string) *ItemDef {
	t.Helper()
	for i := range Items {
		if Items[i].Key == key {
			return &Items[i]
		}
	}
	t.Fatalf("item %s not found", key)
	return nil
}

// 深巡挂载覆盖：恰好 7 项有差异化评估器
func TestDeepAttachmentCoverage(t *testing.T) {
	n := 0
	for _, it := range Items {
		if it.DeepEvaluate != nil {
			n++
			if len(it.DeepQueries) == 0 {
				t.Fatalf("item %s has DeepEvaluate but no DeepQueries", it.Key)
			}
		}
	}
	if n != 7 {
		t.Fatalf("expected 7 deep-differentiated items, got %d", n)
	}
}

// longestAbove：连续段时长、缺数据断开、阈值以下重置
func TestLongestAbove(t *testing.T) {
	base := time.Now().Unix()
	mk := func(vals []float64, stepSec int64) []Sample {
		out := make([]Sample, len(vals))
		for i, v := range vals {
			out[i] = Sample{T: base + int64(i)*stepSec, V: v}
		}
		return out
	}
	// 41 个 1min 采样全 >0 → 持续 40min
	s := mk(make([]float64, 41), 60)
	for i := range s {
		s[i].V = 5
	}
	if d := longestAbove(s, 0, time.Minute); d != 40*time.Minute {
		t.Fatalf("expected 40m, got %v", d)
	}
	// 中间移除 3 个采样（idx21-23）→ idx20→idx24 间隔 4min > 2*step → 断开，
	// 首段 idx0..20 持续 20min，次段 idx24..40 持续 16min → 最长 20min
	s3 := mk(make([]float64, 41), 60)
	for i := range s3 {
		s3[i].V = 5
	}
	s3 = append(s3[:21], s3[24:]...)
	if d := longestAbove(s3, 0, time.Minute); d != 20*time.Minute {
		t.Fatalf("gap should break run, expected 20m, got %v", d)
	}
	// 阈值以下重置：前 10min >0，后 30min =0 → 最长 10min
	s4 := mk(make([]float64, 41), 60)
	for i := range s4 {
		if i <= 10 {
			s4[i].V = 5
		}
	}
	if d := longestAbove(s4, 0, time.Minute); d != 10*time.Minute {
		t.Fatalf("expected 10m, got %v", d)
	}
	// 空序列
	if d := longestAbove(nil, 0, time.Minute); d != 0 {
		t.Fatalf("empty should be 0, got %v", d)
	}
}

// valueAtAgo：取 1h 前最近样本
func TestValueAtAgo(t *testing.T) {
	base := time.Now().Unix()
	var s []Sample
	for i := 0; i <= 72; i++ { // 6h，5min 步长
		v := 900.0
		if i == 60 { // 距末尾 1h
			v = 400
		}
		s = append(s, Sample{T: base + int64(i)*300, V: v})
	}
	v, ok := valueAtAgo(s, time.Hour, 5*time.Minute)
	if !ok || v != 400 {
		t.Fatalf("expected 400 at 1h ago, got %v ok=%v", v, ok)
	}
	if _, ok := valueAtAgo(nil, time.Hour, 5*time.Minute); ok {
		t.Fatal("empty series should return false")
	}
}

// URP 深巡：持续 ≥30min 升 CRIT；<30min 维持快巡占比口径
func TestDeepUnderReplicated(t *testing.T) {
	it := itemByKey(t, "under_replicated")
	base := time.Now().Unix()
	series := func(minutes int) []Sample {
		var s []Sample
		for i := 0; i <= 60; i++ {
			v := 0.0
			if i > 60-minutes {
				v = 5
			}
			s = append(s, Sample{T: base + int64(i)*60, V: v})
		}
		return s
	}
	v := Values{"urp": f(5), "partitions": f(1000)} // 占比 0.5% → 快巡 WARN

	// 持续 40min → CRIT
	d := &DeepData{Instant: Values{}, Ranges: map[string][]Sample{"urp_series": series(40)}}
	if o := it.DeepEvaluate(v, d); o.Level != models.InspectionLevelCrit {
		t.Fatalf("persist 40m should CRIT, got %s", o.Level)
	}
	// 持续 10min → 维持 WARN
	d2 := &DeepData{Instant: Values{}, Ranges: map[string][]Sample{"urp_series": series(10)}}
	if o := it.DeepEvaluate(v, d2); o.Level != models.InspectionLevelWarn {
		t.Fatalf("persist 10m should stay WARN, got %s", o.Level)
	}
	// urp=0 → OK
	d3 := &DeepData{Instant: Values{}, Ranges: map[string][]Sample{"urp_series": series(40)}}
	if o := it.DeepEvaluate(Values{"urp": f(0), "partitions": f(1000)}, d3); o.Level != models.InspectionLevelOK {
		t.Fatalf("urp 0 should OK, got %s", o.Level)
	}
}

// Lag 深巡：1h 翻倍且 >5min → 持续恶化 CRIT；未翻倍维持 WARN
func TestDeepLagCatchup(t *testing.T) {
	it := itemByKey(t, "lag_catchup")
	base := time.Now().Unix()
	series := func(prev float64) []Sample {
		var s []Sample
		for i := 0; i <= 72; i++ {
			v := 1000.0
			if i == 60 {
				v = prev
			}
			s = append(s, Sample{T: base + int64(i)*300, V: v})
		}
		return s
	}
	v := Values{"lag_seconds": f(1000)} // 快巡 WARN（5min–2h）

	d := &DeepData{Instant: Values{}, Ranges: map[string][]Sample{"lag_series": series(400)}}
	if o := it.DeepEvaluate(v, d); o.Level != models.InspectionLevelCrit {
		t.Fatalf("worsening (400→1000) should CRIT, got %s", o.Level)
	}
	d2 := &DeepData{Instant: Values{}, Ranges: map[string][]Sample{"lag_series": series(900)}}
	if o := it.DeepEvaluate(v, d2); o.Level != models.InspectionLevelWarn {
		t.Fatalf("stable (900→1000) should stay WARN, got %s", o.Level)
	}
	// ≤5min 不升级
	if o := it.DeepEvaluate(Values{"lag_seconds": f(200)}, d); o.Level != models.InspectionLevelOK {
		t.Fatalf("lag 200s should OK, got %s", o.Level)
	}
}

// Broker 深巡：当前齐全但 7 天内曾掉线 → WARN；当前缺失维持 CRIT 否决
func TestDeepBrokerOnline(t *testing.T) {
	it := itemByKey(t, "broker_online")
	v := Values{"active": f(3), "expected": f(3), "fenced": f(0)}

	d := &DeepData{Instant: Values{"min_7d": f(2)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d); o.Level != models.InspectionLevelWarn {
		t.Fatalf("flapping should WARN, got %s", o.Level)
	}
	d2 := &DeepData{Instant: Values{"min_7d": f(3)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d2); o.Level != models.InspectionLevelOK {
		t.Fatalf("no flapping should OK, got %s", o.Level)
	}
	// 当前缺失 → CRIT（否决语义不变）
	vDown := Values{"active": f(2), "expected": f(3), "fenced": f(0)}
	if o := it.DeepEvaluate(vDown, d); o.Level != models.InspectionLevelCrit {
		t.Fatalf("missing broker should CRIT, got %s", o.Level)
	}
}

// Controller 深巡：7 天 unclean >0 → CRIT 否决
func TestDeepControllerStability(t *testing.T) {
	it := itemByKey(t, "controller_stability")
	v := Values{"queue_ms": f(10)}
	d := &DeepData{Instant: Values{"unclean_7d": f(1)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d); o.Level != models.InspectionLevelCrit {
		t.Fatalf("unclean 7d should CRIT, got %s", o.Level)
	}
	d2 := &DeepData{Instant: Values{"unclean_7d": f(0)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d2); o.Level != models.InspectionLevelOK {
		t.Fatalf("clean 7d should OK, got %s", o.Level)
	}
}

// 磁盘趋势深巡：30d 窗口，days<7 → CRIT；无增长 → OK
func TestDeepDiskTrend(t *testing.T) {
	it := itemByKey(t, "disk_trend")
	d := &DeepData{Instant: Values{"deriv": f(1e-7), "days": f(5)}, Ranges: map[string][]Sample{}}
	o := it.DeepEvaluate(Values{}, d)
	if o.Level != models.InspectionLevelCrit {
		t.Fatalf("days 5 should CRIT, got %s", o.Level)
	}
	if o.Evidence["window"] != "30d" {
		t.Fatalf("deep window should 30d, got %v", o.Evidence["window"])
	}
	d2 := &DeepData{Instant: Values{"deriv": f(0)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(Values{}, d2); o.Level != models.InspectionLevelOK {
		t.Fatalf("no growth should OK, got %s", o.Level)
	}
	// 无数据 → UNEVALUATED
	d3 := &DeepData{Instant: Values{}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(Values{}, d3); o.Level != models.InspectionLevelUnevaluated {
		t.Fatalf("missing data should UNEVALUATED, got %s", o.Level)
	}
}

// ISR 深巡：6h shrink 超阈 → CRIT
func TestDeepIsrStability(t *testing.T) {
	it := itemByKey(t, "isr_stability")
	v := Values{"maxlag": f(0)}
	d := &DeepData{Instant: Values{"shrink_rate": f(0.6)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d); o.Level != models.InspectionLevelCrit {
		t.Fatalf("shrink 0.6 should CRIT, got %s", o.Level)
	}
	d2 := &DeepData{Instant: Values{"shrink_rate": f(0.01)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d2); o.Level != models.InspectionLevelOK {
		t.Fatalf("shrink 0.01 should OK, got %s", o.Level)
	}
}

// 请求错误深巡：1h 均值超阈 → CRIT
func TestDeepRequestErrors(t *testing.T) {
	it := itemByKey(t, "request_errors")
	v := Values{"present": f(10)}
	d := &DeepData{Instant: Values{"errors": f(2)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d); o.Level != models.InspectionLevelCrit {
		t.Fatalf("errors 2/s should CRIT, got %s", o.Level)
	}
	d2 := &DeepData{Instant: Values{"errors": f(0)}, Ranges: map[string][]Sample{}}
	if o := it.DeepEvaluate(v, d2); o.Level != models.InspectionLevelOK {
		t.Fatalf("errors 0 should OK, got %s", o.Level)
	}
}

// parseRangeSamples：正常解析 / 空结果 / 畸形响应
func TestParseRangeSamples(t *testing.T) {
	raw := []byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1700000000,"1.5"],[1700000060,"2"],[1700000120,"NaN"]]}]}}`)
	s := parseRangeSamples(raw)
	if len(s) != 2 || s[0].V != 1.5 || s[1].V != 2 {
		t.Fatalf("unexpected samples: %+v", s)
	}
	if parseRangeSamples([]byte(`{"status":"success","data":{"result":[]}}`)) != nil {
		t.Fatal("empty result should nil")
	}
	if parseRangeSamples([]byte(`not json`)) != nil {
		t.Fatal("malformed should nil")
	}
	// 与 json 包兼容性自检（避免 struct tag 拼写错误静默丢数据）
	var probe promRangeResponse
	if err := json.Unmarshal(raw, &probe); err != nil || probe.Status != "success" {
		t.Fatalf("probe unmarshal failed: %v", err)
	}
}
