package inspection

import (
	"testing"

	"kafka-management-platform/internal/models"
)

func f(v float64) *float64 { return &v }

// 注册表完整性：17 项、总分 100、5 个否决项、五维权重 30/20/20/20/10
func TestItemsRegistryIntegrity(t *testing.T) {
	if len(Items) != 17 {
		t.Fatalf("expected 17 items, got %d", len(Items))
	}
	if TotalWeight() != 100 {
		t.Fatalf("expected total weight 100, got %v", TotalWeight())
	}
	veto := 0
	dimWeight := map[string]float64{}
	keys := map[string]bool{}
	for _, it := range Items {
		if keys[it.Key] {
			t.Fatalf("duplicate item key: %s", it.Key)
		}
		keys[it.Key] = true
		if it.Veto {
			veto++
		}
		dimWeight[it.Dimension] += it.Weight
		if it.Evaluate == nil || len(it.Queries) == 0 {
			t.Fatalf("item %s missing evaluator or queries", it.Key)
		}
	}
	if veto != 5 {
		t.Fatalf("expected 5 veto items, got %d", veto)
	}
	expect := map[string]float64{
		DimClusterHealth: 30, DimReplicaISR: 20, DimConsumerGroup: 20,
		DimResourceDisk: 20, DimPerformance: 10,
	}
	for dim, w := range expect {
		if dimWeight[dim] != w {
			t.Fatalf("dimension %s weight expected %v, got %v", dim, w, dimWeight[dim])
		}
	}
}

func allOK() map[string]Outcome {
	m := map[string]Outcome{}
	for _, it := range Items {
		m[it.Key] = Outcome{Level: models.InspectionLevelOK}
	}
	return m
}

// 全 OK → 满分 100、OK 档
func TestScoreAllOK(t *testing.T) {
	cs := ScoreCluster(Items, allOK())
	if cs.Score != 100 || cs.Grade != models.InspectionGradeOK || cs.Coverage != 1 {
		t.Fatalf("unexpected: %+v", cs)
	}
}

// 一票否决优先于分数：仅 offline_partitions CRIT（扣 8 分，账面 92 分仍应 CRIT）
func TestVetoOverridesScore(t *testing.T) {
	m := allOK()
	m["offline_partitions"] = Outcome{Level: models.InspectionLevelCrit}
	cs := ScoreCluster(Items, m)
	if cs.Score != 92 {
		t.Fatalf("expected raw-normalized score 92, got %v", cs.Score)
	}
	if cs.Grade != models.InspectionGradeCrit || !cs.VetoHit {
		t.Fatalf("veto should force CRIT: %+v", cs)
	}
	if len(cs.VetoItems) != 1 || cs.VetoItems[0] != "offline_partitions" {
		t.Fatalf("unexpected veto items: %v", cs.VetoItems)
	}
}

// 非否决项 CRIT 不触发否决：disk_usage CRIT（扣 12）→ 88 分 WARN
func TestNonVetoCrit(t *testing.T) {
	m := allOK()
	m["disk_usage"] = Outcome{Level: models.InspectionLevelCrit}
	cs := ScoreCluster(Items, m)
	if cs.VetoHit {
		t.Fatal("disk_usage is not a veto item")
	}
	if cs.Score != 88 || cs.Grade != models.InspectionGradeWarn {
		t.Fatalf("expected 88/WARN, got %v/%s", cs.Score, cs.Grade)
	}
}

// WARN 扣半分：lag_catchup WARN（12→6）→ 94 分 OK
func TestWarnHalfDeduction(t *testing.T) {
	m := allOK()
	m["lag_catchup"] = Outcome{Level: models.InspectionLevelWarn}
	cs := ScoreCluster(Items, m)
	if cs.Score != 94 || cs.Grade != models.InspectionGradeOK {
		t.Fatalf("expected 94/OK, got %v/%s", cs.Score, cs.Grade)
	}
}

// 缺数据归一化：磁盘两项（16 分）UNEVALUATED，其余全 OK → 仍 100 分 OK，覆盖率 0.84
func TestUnevaluatedNormalization(t *testing.T) {
	m := allOK()
	m["disk_usage"] = Outcome{Level: models.InspectionLevelUnevaluated}
	m["disk_trend"] = Outcome{Level: models.InspectionLevelUnevaluated}
	cs := ScoreCluster(Items, m)
	if cs.Score != 100 || cs.Grade != models.InspectionGradeOK {
		t.Fatalf("missing data must not drag score: %+v", cs)
	}
	if cs.EvaluatedWeight != 84 || cs.Coverage != 0.84 {
		t.Fatalf("unexpected coverage: %+v", cs)
	}
}

// 覆盖率不足：仅 5 项可评估（权重 40，覆盖率 0.4 <0.6）→ UNGRADED
func TestLowCoverageUngraded(t *testing.T) {
	m := map[string]Outcome{}
	for _, it := range Items {
		m[it.Key] = Outcome{Level: models.InspectionLevelUnevaluated}
	}
	for _, k := range []string{"controller_active", "offline_partitions", "broker_online", "offline_log_dirs", "under_replicated"} {
		m[k] = Outcome{Level: models.InspectionLevelOK}
	}
	cs := ScoreCluster(Items, m)
	if cs.Grade != models.InspectionGradeUngraded {
		t.Fatalf("expected UNGRADED, got %s (coverage %v)", cs.Grade, cs.Coverage)
	}
}

// 否决项缺数据不触发否决（UNEVALUATED ≠ CRIT）
func TestVetoItemUnevaluatedNoVeto(t *testing.T) {
	m := allOK()
	m["controller_active"] = Outcome{Level: models.InspectionLevelUnevaluated}
	cs := ScoreCluster(Items, m)
	if cs.VetoHit || cs.Grade != models.InspectionGradeOK {
		t.Fatalf("unevaluated veto item must not veto: %+v", cs)
	}
}

// 分档边界：89.9→WARN，75→WARN，74.9→CRIT
func TestGradeBoundaries(t *testing.T) {
	// 用权重构造精确分数：under_replicated(10) WARN → 95；组合多项逼近边界
	m := allOK()
	m["under_replicated"] = Outcome{Level: models.InspectionLevelWarn} // -5 → 95 OK
	m["disk_usage"] = Outcome{Level: models.InspectionLevelWarn}       // -6 → 89 WARN
	cs := ScoreCluster(Items, m)
	if cs.Score != 89 || cs.Grade != models.InspectionGradeWarn {
		t.Fatalf("expected 89/WARN, got %v/%s", cs.Score, cs.Grade)
	}
	m["lag_catchup"] = Outcome{Level: models.InspectionLevelWarn}   // -6 → 83 WARN
	m["isr_stability"] = Outcome{Level: models.InspectionLevelCrit} // -4 → 79 WARN
	m["handler_idle"] = Outcome{Level: models.InspectionLevelCrit}  // -4 → 75 WARN（边界含）
	cs = ScoreCluster(Items, m)
	if cs.Score != 75 || cs.Grade != models.InspectionGradeWarn {
		t.Fatalf("expected 75/WARN, got %v/%s", cs.Score, cs.Grade)
	}
	m["size_skew"] = Outcome{Level: models.InspectionLevelCrit} // -2 → 73 CRIT
	cs = ScoreCluster(Items, m)
	if cs.Score != 73 || cs.Grade != models.InspectionGradeCrit {
		t.Fatalf("expected 73/CRIT, got %v/%s", cs.Score, cs.Grade)
	}
}

// 整体结论取最差
func TestOverallGrade(t *testing.T) {
	cases := []struct {
		grades []string
		want   string
	}{
		{[]string{"OK", "OK"}, "OK"},
		{[]string{"OK", "WARN"}, "WARN"},
		{[]string{"WARN", "CRIT", "OK"}, "CRIT"},
		{[]string{"OK", "UNGRADED"}, "OK"},
		{[]string{"UNGRADED", "UNGRADED"}, "INSUFFICIENT"},
		{nil, "INSUFFICIENT"},
	}
	for _, c := range cases {
		if got := OverallGrade(c.grades); got != c.want {
			t.Fatalf("OverallGrade(%v) = %s, want %s", c.grades, got, c.want)
		}
	}
}

// 关键评估器行为：磁盘 80/90、lag 追平时间、unclean 否决、缺数据
func TestKeyEvaluators(t *testing.T) {
	byKey := map[string]ItemDef{}
	for _, it := range Items {
		byKey[it.Key] = it
	}

	// 磁盘：0.79 OK / 0.80 WARN / 0.90 CRIT / 无数据 UNEVALUATED
	disk := byKey["disk_usage"]
	if o := disk.Evaluate(Values{"usage": f(0.79)}); o.Level != models.InspectionLevelOK {
		t.Fatalf("disk 0.79 should OK: %s", o.Level)
	}
	if o := disk.Evaluate(Values{"usage": f(0.80)}); o.Level != models.InspectionLevelWarn {
		t.Fatalf("disk 0.80 should WARN: %s", o.Level)
	}
	if o := disk.Evaluate(Values{"usage": f(0.90)}); o.Level != models.InspectionLevelCrit {
		t.Fatalf("disk 0.90 should CRIT: %s", o.Level)
	}
	if o := disk.Evaluate(Values{}); o.Level != models.InspectionLevelUnevaluated {
		t.Fatalf("disk missing should UNEVALUATED: %s", o.Level)
	}

	// lag：300s OK / 1800s WARN / 7201s CRIT
	lag := byKey["lag_catchup"]
	if o := lag.Evaluate(Values{"lag_seconds": f(300)}); o.Level != models.InspectionLevelOK {
		t.Fatalf("lag 300 should OK: %s", o.Level)
	}
	if o := lag.Evaluate(Values{"lag_seconds": f(1800)}); o.Level != models.InspectionLevelWarn {
		t.Fatalf("lag 1800 should WARN: %s", o.Level)
	}
	if o := lag.Evaluate(Values{"lag_seconds": f(7201)}); o.Level != models.InspectionLevelCrit {
		t.Fatalf("lag 7201 should CRIT: %s", o.Level)
	}

	// unclean 选举 >0 → CRIT（否决项）
	ctrl := byKey["controller_stability"]
	o := ctrl.Evaluate(Values{"unclean": f(1), "queue_ms": f(10)})
	if o.Level != models.InspectionLevelCrit {
		t.Fatalf("unclean>0 should CRIT: %s", o.Level)
	}

	// controller=0 → CRIT；=1 → OK
	ca := byKey["controller_active"]
	if o := ca.Evaluate(Values{"controller": f(0)}); o.Level != models.InspectionLevelCrit {
		t.Fatalf("controller 0 should CRIT: %s", o.Level)
	}
	if o := ca.Evaluate(Values{"controller": f(1)}); o.Level != models.InspectionLevelOK {
		t.Fatalf("controller 1 should OK: %s", o.Level)
	}

	// 消费停滞：有 lag 组但停滞计数缺失（=0）→ OK；≥1 → CRIT
	st := byKey["consume_stalled"]
	if o := st.Evaluate(Values{"lag_groups": f(3)}); o.Level != models.InspectionLevelOK {
		t.Fatalf("stalled 0 should OK: %s", o.Level)
	}
	if o := st.Evaluate(Values{"lag_groups": f(3), "stalled": f(1)}); o.Level != models.InspectionLevelCrit {
		t.Fatalf("stalled 1 should CRIT: %s", o.Level)
	}
}

// PromQL 渲染：占位符替换且不含残留
func TestRenderPromQL(t *testing.T) {
	q := renderPromQL(`max(x{`+base+`})`, 42)
	if q != `max(x{app="kmanager",cluster_id="42"})` {
		t.Fatalf("unexpected render: %s", q)
	}
}

// 回归（2026-12-18 详情空白 bug）：明细行必须绑定报告 ID，
// 否则以 report_id=0 落库，详情按 report_id 查询为空。
func TestBindReportID(t *testing.T) {
	cr := &models.InspectionClusterResult{ClusterID: 7}
	items := []*models.InspectionItemResult{
		{ClusterID: 7, ItemKey: "disk_usage"},
		{ClusterID: 7, ItemKey: "lag_catchup"},
	}
	bindReportID(42, cr, items)
	if cr.ReportID != 42 {
		t.Fatalf("cluster result ReportID = %d, want 42", cr.ReportID)
	}
	for _, it := range items {
		if it.ReportID != 42 {
			t.Fatalf("item %s ReportID = %d, want 42", it.ItemKey, it.ReportID)
		}
	}
	// nil 防御
	bindReportID(42, nil, []*models.InspectionItemResult{nil})
}
