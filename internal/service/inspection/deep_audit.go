package inspection

// deep_audit.go —— 深巡审计层（2026-12-21，Boss 要求拉开深巡差异）
//
// 定位：快巡/深巡共享 17 项计分模型（总分 100，可比）；深巡额外执行 8 项审计，
// 只出发现（OK/WARN/CRIT + 证据 + 涉及实体清单），Weight=0 不计分、不否决。
// 审计回答的是「风险积累与合规」，计分回答的是「当前健康」——两层正交。
//
// 8 项审计（全部基于现有采集管道，只读）：
//  1. 低副本 topic（RF=1 CRIT 发现 / RF=2 WARN）
//  2. 疑似僵尸 topic（7 天无写入，候选确认非定罪）
//  3. 长期僵尸消费组（7 天无成员且有 lag）
//  4. 分区迁移卡住（当前 reassigning 非 0）
//  5. Topic 删除卡住（topicsineligibletodeletecount，需新版 collector 映射）
//  6. broker 重启事件（7 天 process_start_time 变化次数）
//  7. 消费组 rebalance 风暴（7 天成员数变化 >50 次）
//  8. 采集质量自查（7 天 admin/jmx 采集可用率 <99%）

import (
	"fmt"
	"strings"

	"kafka-management-platform/internal/models"
)

// DimDeepAudit 审计项维度名（前端明细表按此分组展示）
const DimDeepAudit = "深巡审计"

// AuditItemDef 深巡审计项定义
type AuditItemDef struct {
	Key       string
	Name      string
	Queries   []QuerySpec // 即时标量查询
	ListQuery string      // 可选：多序列查询，提取涉及实体名（topic/consumergroup 标签）
	Evaluate  func(v Values, entities []string) Outcome
}

// entityNote 实体清单截断拼接（最多 20 个，避免报告过长）
func entityNote(entities []string) string {
	if len(entities) == 0 {
		return ""
	}
	shown := entities
	suffix := ""
	if len(shown) > 20 {
		shown = shown[:20]
		suffix = fmt.Sprintf(" 等共 %d 个", len(entities))
	}
	return "：" + strings.Join(shown, ", ") + suffix
}

// AuditItems 深巡审计注册表（顺序即展示顺序）
var AuditItems = []AuditItemDef{
	{
		Key: "audit_low_replicas", Name: "低副本 Topic（RF<3）",
		Queries: []QuerySpec{
			{"present", `count(kafka_topic_partition_replicas{` + base + `})`},
			{"rf1", `count(kafka_topic_partition_replicas{` + base + `} < 2)`},
			{"rf2", `count(kafka_topic_partition_replicas{` + base + `} == 2)`},
		},
		ListQuery: `count by (topic)(kafka_topic_partition_replicas{` + base + `,topic!~"__.*"} < 3)`,
		Evaluate: func(v Values, entities []string) Outcome {
			if _, has := val(v, "present"); !has {
				return uneval("分区副本数指标无数据（Admin 采集未运行）")
			}
			rf1, _ := val(v, "rf1") // 空结果=0
			rf2, _ := val(v, "rf2")
			e := ev("rf1_partitions", rf1, "rf2_partitions", rf2, "topics", entities)
			if rf1 > 0 {
				return crit(fmt.Sprintf("%.0f 个分区副本数=1，broker 故障即丢数据%s", rf1, entityNote(entities)), e)
			}
			if rf2 > 0 {
				return warn(fmt.Sprintf("%.0f 个分区副本数=2，单 broker 故障即低于 min.isr 风险%s", rf2, entityNote(entities)), e)
			}
			return ok("全部 topic 副本数 ≥3", e)
		},
	},
	{
		Key: "audit_zombie_topics", Name: "疑似僵尸 Topic（7 天无写入）",
		Queries: []QuerySpec{
			{"present", `count(kafka_topic_partition_current_offset{` + base + `,topic!~"__.*"})`},
			{"n", `count(sum by (topic)(increase(kafka_topic_partition_current_offset{` + base + `,topic!~"__.*"}[7d])) == 0)`},
		},
		ListQuery: `sum by (topic)(increase(kafka_topic_partition_current_offset{` + base + `,topic!~"__.*"}[7d])) == 0`,
		Evaluate: func(v Values, entities []string) Outcome {
			if _, has := val(v, "present"); !has {
				return uneval("分区 offset 指标无数据")
			}
			n, _ := val(v, "n")
			e := ev("zombie_topic_count", n, "topics", entities)
			if n > 0 {
				return warn(fmt.Sprintf("%.0f 个 topic 7 天无写入（候选清单，需业务确认后处置，勿直接删除）%s", n, entityNote(entities)), e)
			}
			return ok("近 7 天全部 topic 有写入", e)
		},
	},
	{
		Key: "audit_zombie_groups", Name: "长期僵尸消费组（7 天无成员且有 lag）",
		Queries: []QuerySpec{
			{"present", `count(kafka_consumergroup_members{` + base + `,consumergroup!~"__.*"})`},
			{"n", `count((max_over_time(kafka_consumergroup_members{` + base + `,consumergroup!~"__.*"}[7d]) == 0) and on(consumergroup) (sum by (consumergroup)(kafka_consumergroup_lag_sum{` + base + `,consumergroup!~"__.*"}) > 0))`},
		},
		ListQuery: `(max_over_time(kafka_consumergroup_members{` + base + `,consumergroup!~"__.*"}[7d]) == 0) and on(consumergroup) (sum by (consumergroup)(kafka_consumergroup_lag_sum{` + base + `,consumergroup!~"__.*"}) > 0)`,
		Evaluate: func(v Values, entities []string) Outcome {
			if _, has := val(v, "present"); !has {
				return uneval("消费组成员指标无数据")
			}
			n, _ := val(v, "n")
			e := ev("zombie_group_count", n, "groups", entities)
			if n > 0 {
				return warn(fmt.Sprintf("%.0f 个消费组连续 7 天无成员但 lag 遗留，清理候选%s", n, entityNote(entities)), e)
			}
			return ok("无长期僵尸消费组", e)
		},
	},
	{
		Key: "audit_stuck_reassign", Name: "分区迁移卡住",
		Queries: []QuerySpec{
			{"cur", `max(kafka_server_replicamanager_reassigningpartitions{` + base + `})`},
			{"max7d", `max(max_over_time(kafka_server_replicamanager_reassigningpartitions{` + base + `}[7d]))`},
		},
		Evaluate: func(v Values, entities []string) Outcome {
			cur, has := val(v, "cur")
			if !has {
				return uneval("reassigningpartitions 指标无数据")
			}
			max7d, _ := val(v, "max7d")
			e := ev("reassigning_now", cur, "reassigning_max_7d", max7d)
			if cur > 0 {
				return warn(fmt.Sprintf("当前 %.0f 个分区迁移中（7 天峰值 %.0f），长期非 0 需排查卡住/限流", cur, max7d), e)
			}
			if max7d > 0 {
				return ok(fmt.Sprintf("周内曾有分区迁移（峰值 %.0f），已完成", max7d), e)
			}
			return ok("无分区迁移", e)
		},
	},
	{
		Key: "audit_stuck_delete", Name: "Topic 删除卡住",
		Queries: []QuerySpec{
			{"n", `max(kafka_controller_kafkacontroller_topicsineligibletodeletecount{` + base + `})`},
		},
		Evaluate: func(v Values, entities []string) Outcome {
			n, has := val(v, "n")
			if !has {
				return uneval("topicsineligibletodeletecount 无数据（需新版 collector 映射或 JMX 未配置）")
			}
			e := ev("topics_ineligible_to_delete", n)
			if n > 0 {
				return warn(fmt.Sprintf("%.0f 个 topic 删除卡住（存在离线副本/迁移中），需人工介入", n), e)
			}
			return ok("无删除卡住 topic", e)
		},
	},
	{
		Key: "audit_broker_restarts", Name: "Broker 重启事件（7 天）",
		Queries: []QuerySpec{
			{"n", `sum(changes(process_start_time_seconds{` + base + `}[7d]))`},
		},
		Evaluate: func(v Values, entities []string) Outcome {
			n, has := val(v, "n")
			if !has {
				return uneval("process_start_time_seconds 无数据（JMX 未配置）")
			}
			e := ev("restart_events_7d", n)
			if n > 0 {
				return warn(fmt.Sprintf("7 天内 broker 进程重启 %.0f 次，核对是否计划内变更/异常退出", n), e)
			}
			return ok("7 天内无 broker 重启", e)
		},
	},
	{
		Key: "audit_rebalance_storm", Name: "消费组 Rebalance 风暴（7 天）",
		Queries: []QuerySpec{
			{"n", `max(changes(kafka_consumergroup_members{` + base + `,consumergroup!~"__.*"}[7d]))`},
		},
		Evaluate: func(v Values, entities []string) Outcome {
			n, has := val(v, "n")
			if !has {
				return uneval("消费组成员指标无数据")
			}
			e := ev("max_member_changes_7d", n, "warn_threshold", 50)
			if n > 50 {
				return warn(fmt.Sprintf("单消费组 7 天成员数变化 %.0f 次（>50），疑似 rebalance 风暴，排查会话超时/频繁扩缩", n), e)
			}
			return ok("消费组成员稳定", e)
		},
	},
	{
		Key: "audit_collect_quality", Name: "采集质量自查（7 天可用率）",
		Queries: []QuerySpec{
			{"admin", `min(avg_over_time(kafka_cluster_collector_source_up{` + base + `,source="admin"}[7d]))`},
			{"jmx", `min(avg_over_time(kafka_cluster_collector_source_up{` + base + `,source="jmx"}[7d]))`},
		},
		Evaluate: func(v Values, entities []string) Outcome {
			admin, hasA := val(v, "admin")
			jmx, hasJ := val(v, "jmx")
			if !hasA && !hasJ {
				return uneval("采集可用率指标无数据（collector 未运行）")
			}
			e := ev("admin_availability_7d", admin, "jmx_availability_7d", jmx, "warn_below", 0.99)
			var problems []string
			if hasA && admin < 0.99 {
				problems = append(problems, fmt.Sprintf("Admin 采集可用率 %.2f%%", admin*100))
			}
			if hasJ && jmx < 0.99 {
				problems = append(problems, fmt.Sprintf("JMX 采集可用率 %.2f%%", jmx*100))
			}
			if len(problems) > 0 {
				return warn(strings.Join(problems, "、")+"（<99%），巡检/监控数据可能不完整，排查 collector 与 exporter", e)
			}
			return ok("7 天采集可用率 ≥99%", e)
		},
	},
}

// SeriesEntity 即时查询多序列结果（用于审计实体清单）
type SeriesEntity struct {
	Labels map[string]string
	Value  float64
}

// extractEntities 从多序列结果提取实体名（topic/consumergroup 标签优先）
func extractEntities(series []SeriesEntity) []string {
	out := make([]string, 0, len(series))
	for _, s := range series {
		name := s.Labels["topic"]
		if name == "" {
			name = s.Labels["consumergroup"]
		}
		if name == "" {
			continue
		}
		out = append(out, name)
	}
	return out
}

// auditLevelScore 审计项不计分（Weight=0），保留函数语义占位说明
func auditOutcomeToItem(clusterID int64, a AuditItemDef, o Outcome, evidenceJSON string) *models.InspectionItemResult {
	return &models.InspectionItemResult{
		ClusterID: clusterID,
		ItemKey:   a.Key,
		ItemName:  a.Name,
		Dimension: DimDeepAudit,
		Weight:    0,
		Score:     0,
		Level:     o.Level,
		Veto:      false,
		Evidence:  evidenceJSON,
		Reason:    o.Reason,
	}
}
