package inspection

import (
	"strings"
	"testing"

	"kafka-management-platform/internal/models"
)

func auditByKey(t *testing.T, key string) AuditItemDef {
	t.Helper()
	for _, a := range AuditItems {
		if a.Key == key {
			return a
		}
	}
	t.Fatalf("audit item %s not found", key)
	return AuditItemDef{}
}

// 审计注册表完整性：8 项、key 唯一、均有评估器
func TestAuditRegistryIntegrity(t *testing.T) {
	if len(AuditItems) != 8 {
		t.Fatalf("expected 8 audit items, got %d", len(AuditItems))
	}
	seen := map[string]bool{}
	for _, a := range AuditItems {
		if seen[a.Key] {
			t.Fatalf("duplicate audit key %s", a.Key)
		}
		seen[a.Key] = true
		if a.Evaluate == nil || len(a.Queries) == 0 {
			t.Fatalf("audit %s missing evaluator/queries", a.Key)
		}
	}
}

// 低副本：RF=1 → CRIT 发现；仅 RF=2 → WARN；全 ≥3 → OK；无数据 → UNEVALUATED
func TestAuditLowReplicas(t *testing.T) {
	a := auditByKey(t, "audit_low_replicas")
	o := a.Evaluate(Values{"present": f(100), "rf1": f(3), "rf2": f(0)}, []string{"t1", "t2"})
	if o.Level != models.InspectionLevelCrit || !strings.Contains(o.Reason, "t1") {
		t.Fatalf("rf1 should CRIT with entities: %+v", o)
	}
	o = a.Evaluate(Values{"present": f(100), "rf2": f(4)}, nil)
	if o.Level != models.InspectionLevelWarn {
		t.Fatalf("rf2 only should WARN: %s", o.Level)
	}
	o = a.Evaluate(Values{"present": f(100)}, nil)
	if o.Level != models.InspectionLevelOK {
		t.Fatalf("all rf>=3 should OK: %s", o.Level)
	}
	o = a.Evaluate(Values{}, nil)
	if o.Level != models.InspectionLevelUnevaluated {
		t.Fatalf("missing data should UNEVALUATED: %s", o.Level)
	}
}

// 僵尸 topic：7 天无写入 → WARN 候选（非定罪），清单进结论
func TestAuditZombieTopics(t *testing.T) {
	a := auditByKey(t, "audit_zombie_topics")
	o := a.Evaluate(Values{"present": f(50), "n": f(2)}, []string{"old_topic_a", "old_topic_b"})
	if o.Level != models.InspectionLevelWarn || !strings.Contains(o.Reason, "old_topic_a") {
		t.Fatalf("zombie topics should WARN with list: %+v", o)
	}
	if !strings.Contains(o.Reason, "确认") {
		t.Fatalf("zombie finding must be candidate-not-conviction: %s", o.Reason)
	}
	o = a.Evaluate(Values{"present": f(50)}, nil)
	if o.Level != models.InspectionLevelOK {
		t.Fatalf("no zombies should OK: %s", o.Level)
	}
}

// 僵尸消费组 / 迁移卡住 / 删除卡住
func TestAuditZombieGroupsAndStuck(t *testing.T) {
	zg := auditByKey(t, "audit_zombie_groups")
	if o := zg.Evaluate(Values{"present": f(10), "n": f(3)}, []string{"g1"}); o.Level != models.InspectionLevelWarn {
		t.Fatalf("zombie groups should WARN: %s", o.Level)
	}
	sr := auditByKey(t, "audit_stuck_reassign")
	if o := sr.Evaluate(Values{"cur": f(5), "max7d": f(5)}, nil); o.Level != models.InspectionLevelWarn {
		t.Fatalf("reassigning now should WARN: %s", o.Level)
	}
	if o := sr.Evaluate(Values{"cur": f(0), "max7d": f(5)}, nil); o.Level != models.InspectionLevelOK {
		t.Fatalf("completed reassignment should OK: %s", o.Level)
	}
	sd := auditByKey(t, "audit_stuck_delete")
	if o := sd.Evaluate(Values{"n": f(2)}, nil); o.Level != models.InspectionLevelWarn {
		t.Fatalf("stuck delete should WARN: %s", o.Level)
	}
	if o := sd.Evaluate(Values{}, nil); o.Level != models.InspectionLevelUnevaluated {
		t.Fatalf("missing metric should UNEVALUATED: %s", o.Level)
	}
}

// 重启事件 / rebalance 风暴
func TestAuditEvents(t *testing.T) {
	br := auditByKey(t, "audit_broker_restarts")
	if o := br.Evaluate(Values{"n": f(2)}, nil); o.Level != models.InspectionLevelWarn {
		t.Fatalf("restarts should WARN: %s", o.Level)
	}
	if o := br.Evaluate(Values{"n": f(0)}, nil); o.Level != models.InspectionLevelOK {
		t.Fatalf("no restarts should OK: %s", o.Level)
	}
	rs := auditByKey(t, "audit_rebalance_storm")
	if o := rs.Evaluate(Values{"n": f(60)}, nil); o.Level != models.InspectionLevelWarn {
		t.Fatalf("60 changes should WARN: %s", o.Level)
	}
	if o := rs.Evaluate(Values{"n": f(10)}, nil); o.Level != models.InspectionLevelOK {
		t.Fatalf("10 changes should OK: %s", o.Level)
	}
}

// 采集质量：可用率 <99% → WARN
func TestAuditCollectQuality(t *testing.T) {
	a := auditByKey(t, "audit_collect_quality")
	if o := a.Evaluate(Values{"admin": f(0.95), "jmx": f(1)}, nil); o.Level != models.InspectionLevelWarn {
		t.Fatalf("admin 95%% should WARN: %s", o.Level)
	}
	if o := a.Evaluate(Values{"admin": f(1), "jmx": f(0.9)}, nil); o.Level != models.InspectionLevelWarn {
		t.Fatalf("jmx 90%% should WARN: %s", o.Level)
	}
	if o := a.Evaluate(Values{"admin": f(1), "jmx": f(1)}, nil); o.Level != models.InspectionLevelOK {
		t.Fatalf("full availability should OK: %s", o.Level)
	}
	if o := a.Evaluate(Values{}, nil); o.Level != models.InspectionLevelUnevaluated {
		t.Fatalf("no data should UNEVALUATED: %s", o.Level)
	}
}

// 实体清单截断（>20 个）
func TestEntityNoteCap(t *testing.T) {
	entities := make([]string, 25)
	for i := range entities {
		entities[i] = "t"
	}
	note := entityNote(entities)
	if !strings.Contains(note, "等共 25 个") {
		t.Fatalf("should cap with total count: %s", note)
	}
	if entityNote(nil) != "" {
		t.Fatal("empty entities should empty note")
	}
}

// parseInstantSeries + extractEntities：标签提取 / NaN 过滤 / 畸形响应
func TestParseInstantSeries(t *testing.T) {
	raw := []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"topic":"t1"},"value":[1700000000,"3"]},{"metric":{"consumergroup":"g1"},"value":[1700000000,"1"]},{"metric":{"topic":"t2"},"value":[1700000000,"NaN"]}]}}`)
	s := parseInstantSeries(raw)
	if len(s) != 2 {
		t.Fatalf("NaN should be filtered, got %d", len(s))
	}
	entities := extractEntities(s)
	if len(entities) != 2 || entities[0] != "t1" || entities[1] != "g1" {
		t.Fatalf("unexpected entities: %v", entities)
	}
	if parseInstantSeries([]byte(`bad`)) != nil {
		t.Fatal("malformed should nil")
	}
	if parseInstantSeries([]byte(`{"status":"success","data":{"result":[]}}`)) != nil {
		t.Fatal("empty should nil")
	}
}

// 审计项落库结构：Weight=0、Dimension=深巡审计、不否决
func TestAuditOutcomeToItem(t *testing.T) {
	a := auditByKey(t, "audit_low_replicas")
	o := crit("test", ev("k", 1))
	it := auditOutcomeToItem(7, a, o, `{"k":1}`)
	if it.Weight != 0 || it.Score != 0 || it.Veto || it.Dimension != DimDeepAudit || it.ClusterID != 7 {
		t.Fatalf("audit item must be weightless/non-veto: %+v", it)
	}
}
