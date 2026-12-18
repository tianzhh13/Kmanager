package inspection

// items.go —— 巡检项注册表（17 项，总分 100，扣分制）
//
// 设计口径（2026-12-18 与 Boss 确认的方案 B 配套设计）：
//   - 五维权重：集群健康 30 / 副本与 ISR 20 / 消费组 20 / 资源磁盘 20 / 性能与 Controller 10；
//   - 每项三档计分：OK=满分，WARN=扣半，CRIT=扣光；缺数据=UNEVALUATED（不计分，归一化）；
//   - 一票否决（5 项）：Controller≠1 / Offline 分区 / Broker 缺失 / 日志目录离线 / unclean 选举，
//     命中直接 CRIT，不被平均分稀释；
//   - 阈值沿用现行巡检口径：磁盘 80/90、leader 40%、Lag 用追平时间（秒）而非绝对条数；
//   - 全部 PromQL 为服务端固定模板（cluster_id 来自平台台账数据库，非用户输入），
//     指标均来自 collector 现有采集管道 + 新增 kafka_log_dir_* 磁盘 gauge。
//
// 已知简化（v1，后续可迭代）：
//   - URP「持续>30min」与 Lag「持续恶化」需要范围查询对比，v1 用即时值判定；
//   - 请求延迟分位数未纳入，性能项以错误率 + 线程空闲率覆盖；
//   - 磁盘仅覆盖 log.dirs 所在文件系统（DescribeLogDirs 口径），根分区不在本平台数据源内。

import (
	"fmt"
	"strings"

	"kafka-management-platform/internal/models"
)

// 维度名（与巡检报告五维矩阵一致）
const (
	DimClusterHealth = "集群健康"
	DimReplicaISR    = "副本与ISR"
	DimConsumerGroup = "消费组"
	DimResourceDisk  = "资源磁盘"
	DimPerformance   = "性能与Controller"
)

// QuerySpec 单条即时查询（PromQL 模板，{{CLUSTER}} 由服务端替换为台账集群 ID）
type QuerySpec struct {
	Name   string
	PromQL string
}

// Values 查询结果集：nil 值表示该查询无数据（序列不存在/查询失败）
type Values map[string]*float64

// Outcome 单项评估结论
type Outcome struct {
	Level    string                 // models.InspectionLevel*
	Reason   string                 // 人读结论（现象+影响）
	Evidence map[string]interface{} // 观测值与阈值
}

// ItemDef 巡检项定义
type ItemDef struct {
	Key       string
	Name      string
	Dimension string
	Weight    float64
	Veto      bool // CRIT 时是否触发一票否决
	Queries   []QuerySpec
	Evaluate  func(v Values) Outcome
}

func ok(reason string, ev map[string]interface{}) Outcome {
	return Outcome{Level: models.InspectionLevelOK, Reason: reason, Evidence: ev}
}
func warn(reason string, ev map[string]interface{}) Outcome {
	return Outcome{Level: models.InspectionLevelWarn, Reason: reason, Evidence: ev}
}
func crit(reason string, ev map[string]interface{}) Outcome {
	return Outcome{Level: models.InspectionLevelCrit, Reason: reason, Evidence: ev}
}
func uneval(reason string) Outcome {
	return Outcome{Level: models.InspectionLevelUnevaluated, Reason: reason, Evidence: map[string]interface{}{}}
}

// val 取查询值；无数据返回 false
func val(v Values, name string) (float64, bool) {
	p := v[name]
	if p == nil {
		return 0, false
	}
	return *p, true
}

func ev(pairs ...interface{}) map[string]interface{} {
	m := make(map[string]interface{}, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		if k, okk := pairs[i].(string); okk {
			m[k] = pairs[i+1]
		}
	}
	return m
}

// renderPromQL 替换集群占位符（clusterID 来自数据库 int64，无注入面）
func renderPromQL(tpl string, clusterID int64) string {
	return strings.ReplaceAll(tpl, "{{CLUSTER}}", fmt.Sprintf("%d", clusterID))
}

const base = `app="kmanager",cluster_id="{{CLUSTER}}"`

// Items 巡检项注册表（顺序即报告展示顺序）
var Items = []ItemDef{
	// ── ① 集群健康（30 分）──────────────────────────────────────────────
	{
		Key: "controller_active", Name: "ActiveControllerCount == 1", Dimension: DimClusterHealth, Weight: 8, Veto: true,
		Queries: []QuerySpec{{"controller", `max(kafka_controller_kafkacontroller_activecontrollercount{` + base + `})`}},
		Evaluate: func(v Values) Outcome {
			n, has := val(v, "controller")
			if !has {
				return uneval("JMX ActiveControllerCount 无数据")
			}
			e := ev("value", n, "expected", 1)
			if n == 1 {
				return ok("Controller 正常（=1）", e)
			}
			return crit(fmt.Sprintf("ActiveControllerCount=%.0f（应为 1），集群元数据管理异常【否决】", n), e)
		},
	},
	{
		Key: "offline_partitions", Name: "OfflinePartitionsCount == 0", Dimension: DimClusterHealth, Weight: 8, Veto: true,
		Queries: []QuerySpec{{"offline", `max(kafka_controller_kafkacontroller_offlinepartitionscount{` + base + `})`}},
		Evaluate: func(v Values) Outcome {
			n, has := val(v, "offline")
			if !has {
				return uneval("JMX OfflinePartitionsCount 无数据")
			}
			e := ev("value", n, "expected", 0)
			if n == 0 {
				return ok("无离线分区", e)
			}
			return crit(fmt.Sprintf("OfflinePartitions=%.0f，分区不可读写【否决】", n), e)
		},
	},
	{
		Key: "broker_online", Name: "Broker 在线数 == 台账预期", Dimension: DimClusterHealth, Weight: 8, Veto: true,
		Queries: []QuerySpec{
			{"active", `max(kafka_controller_kafkacontroller_activebrokercount{` + base + `})`},
			// 预期值 = 近 7 天 Admin 元数据 broker 数的峰值（台账口径的历史基线）
			{"expected", `max(max_over_time(kafka_broker_count{` + base + `}[7d]))`},
			{"expected_now", `max(kafka_broker_count{` + base + `})`},
			{"fenced", `max(kafka_controller_kafkacontroller_fencedbrokercount{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			active, has := val(v, "active")
			if !has {
				return uneval("JMX ActiveBrokerCount 无数据")
			}
			expected, hasExp := val(v, "expected")
			if !hasExp {
				expected, hasExp = val(v, "expected_now") // 无历史基线时退化为当前元数据值
			}
			if !hasExp {
				return uneval("无 broker 数基线（Admin 采集未运行）")
			}
			fenced, _ := val(v, "fenced")
			e := ev("active", active, "expected", expected, "fenced", fenced)
			if active < expected {
				return crit(fmt.Sprintf("在线 broker %.0f < 预期 %.0f，存在掉线 broker【否决】", active, expected), e)
			}
			if fenced > 0 {
				return warn(fmt.Sprintf("fenced broker=%.0f（在线数齐全），关注 broker 抖动", fenced), e)
			}
			return ok("broker 在线数齐全", e)
		},
	},
	{
		Key: "offline_log_dirs", Name: "OfflineLogDirectoryCount == 0", Dimension: DimClusterHealth, Weight: 6, Veto: true,
		Queries: []QuerySpec{
			{"offline_dirs", `max(kafka_log_logmanager_offlinelogdirectorycount{` + base + `})`},
			{"dir_offline", `max(kafka_log_logmanager_logdirectoryoffline{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			n, has := val(v, "offline_dirs")
			m, has2 := val(v, "dir_offline")
			if !has && !has2 {
				return uneval("JMX 日志目录离线指标无数据")
			}
			worst := n
			if m > worst {
				worst = m
			}
			e := ev("offline_log_directory_count", n, "log_directory_offline", m)
			if worst > 0 {
				return crit(fmt.Sprintf("存在离线日志目录（%.0f），磁盘故障风险【否决】", worst), e)
			}
			return ok("日志目录全部在线", e)
		},
	},

	// ── ② 副本与 ISR（20 分）────────────────────────────────────────────
	{
		Key: "under_replicated", Name: "UnderReplicatedPartitions == 0", Dimension: DimReplicaISR, Weight: 10,
		Queries: []QuerySpec{
			{"urp", `sum(kafka_topic_partition_under_replicated_partition{` + base + `})`},
			{"partitions", `sum(kafka_topic_partitions{` + base + `,topic!~"__.*"})`},
		},
		Evaluate: func(v Values) Outcome {
			urp, has := val(v, "urp")
			if !has {
				return uneval("Admin 分区同步指标无数据")
			}
			total, _ := val(v, "partitions")
			ratio := 0.0
			if total > 0 {
				ratio = urp / total
			}
			e := ev("under_replicated", urp, "total_partitions", total, "ratio", ratio, "crit_ratio", 0.01)
			if urp == 0 {
				return ok("无未同步分区", e)
			}
			if ratio >= 0.01 {
				return crit(fmt.Sprintf("未同步分区 %.0f（占比 %.2f%% ≥1%%），副本冗余不足", urp, ratio*100), e)
			}
			return warn(fmt.Sprintf("未同步分区 %.0f（占比 %.2f%% <1%%），关注 ISR 恢复", urp, ratio*100), e)
		},
	},
	{
		Key: "under_min_isr", Name: "UnderMinISRPartitions == 0", Dimension: DimReplicaISR, Weight: 6,
		Queries: []QuerySpec{
			{"under", `max(kafka_server_replicamanager_underminisrpartitioncount{` + base + `})`},
			{"at", `max(kafka_server_replicamanager_atminisrpartitioncount{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			under, has := val(v, "under")
			at, has2 := val(v, "at")
			if !has && !has2 {
				return uneval("JMX min.isr 指标无数据")
			}
			e := ev("under_min_isr", under, "at_min_isr", at)
			if under > 0 {
				return crit(fmt.Sprintf("低于 min.insync.replicas 的分区 %.0f，acks=all 写入将失败", under), e)
			}
			if at > 0 {
				return warn(fmt.Sprintf("处于 min.isr 边缘的分区 %.0f，再掉一个副本即不可写", at), e)
			}
			return ok("ISR 均高于 min.isr", e)
		},
	},
	{
		Key: "isr_stability", Name: "ISR 稳定性（shrink 频率 / follower maxlag）", Dimension: DimReplicaISR, Weight: 4,
		Queries: []QuerySpec{
			{"shrink_rate", `sum(rate(kafka_server_replicamanager_isrshrinks_total{` + base + `}[30m]))`},
			{"maxlag", `max(kafka_server_replicafetchermanager_maxlag{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			shrink, has := val(v, "shrink_rate")
			maxlag, has2 := val(v, "maxlag")
			if !has && !has2 {
				return uneval("JMX ISR 稳定性指标无数据")
			}
			e := ev("shrink_rate_per_s", shrink, "follower_maxlag", maxlag,
				"warn_shrink", 0.05, "crit_shrink", 0.5, "warn_maxlag", 10000, "crit_maxlag", 100000)
			if shrink > 0.5 || maxlag > 100000 {
				return crit(fmt.Sprintf("ISR 持续收缩不恢复（shrink=%.3f/s, maxlag=%.0f）", shrink, maxlag), e)
			}
			if shrink > 0.05 || maxlag > 10000 {
				return warn(fmt.Sprintf("ISR 抖动或副本追赶滞后（shrink=%.3f/s, maxlag=%.0f）", shrink, maxlag), e)
			}
			return ok("ISR 稳定", e)
		},
	},

	// ── ③ 消费组（20 分）────────────────────────────────────────────────
	{
		Key: "lag_catchup", Name: "Lag 追平时间（按组取最差）", Dimension: DimConsumerGroup, Weight: 12,
		Queries: []QuerySpec{
			{"lag_seconds", `max(kafka_consumergroup_lag_seconds{` + base + `,consumergroup!~"__.*"})`},
		},
		Evaluate: func(v Values) Outcome {
			sec, has := val(v, "lag_seconds")
			if !has {
				return uneval("无 lag_seconds 数据（消费组无 lag 或采集未运行）")
			}
			e := ev("worst_lag_seconds", sec, "warn_seconds", 300, "crit_seconds", 7200)
			if sec <= 300 {
				return ok(fmt.Sprintf("最差追平时间 %.0fs（≤5min）", sec), e)
			}
			if sec <= 7200 {
				return warn(fmt.Sprintf("最差追平时间 %.0fs（5min–2h），消费滞后", sec), e)
			}
			return crit(fmt.Sprintf("最差追平时间 %.0fs（>2h），消费严重积压", sec), e)
		},
	},
	{
		Key: "zombie_groups", Name: "僵尸/空消费组（无成员且有 lag）", Dimension: DimConsumerGroup, Weight: 4,
		Queries: []QuerySpec{
			{"groups_present", `count(kafka_consumergroup_members{` + base + `,consumergroup!~"__.*"})`},
			{"zombie", `count((kafka_consumergroup_members{` + base + `,consumergroup!~"__.*"} == 0) and on(consumergroup) (sum by (consumergroup) (kafka_consumergroup_lag_sum{` + base + `,consumergroup!~"__.*"}) > 0))`},
		},
		Evaluate: func(v Values) Outcome {
			_, has := val(v, "groups_present")
			if !has {
				return uneval("消费组成员指标无数据")
			}
			n, _ := val(v, "zombie") // 无匹配=0 个僵尸组
			e := ev("zombie_groups", n, "warn_count", 1, "crit_count", 5)
			if n == 0 {
				return ok("无僵尸消费组", e)
			}
			if n >= 5 {
				return crit(fmt.Sprintf("僵尸消费组 %.0f 个（无成员但 lag 堆积），大量无人认领积压", n), e)
			}
			return warn(fmt.Sprintf("僵尸消费组 %.0f 个（无成员但 lag>0），建议确认后清理", n), e)
		},
	},
	{
		Key: "consume_stalled", Name: "消费停滞（有 lag 且消费速率为 0）", Dimension: DimConsumerGroup, Weight: 4,
		Queries: []QuerySpec{
			{"lag_groups", `count(sum by (consumergroup) (kafka_consumergroup_lag_sum{` + base + `,consumergroup!~"__.*"}) > 0)`},
			{"stalled", `count((sum by (consumergroup) (kafka_consumergroup_lag_sum{` + base + `,consumergroup!~"__.*"}) > 0) unless on(consumergroup) (sum by (consumergroup) (rate(kafka_consumergroup_current_offset{` + base + `,consumergroup!~"__.*"}[5m])) > 0))`},
		},
		Evaluate: func(v Values) Outcome {
			lagGroups, has := val(v, "lag_groups")
			if !has {
				return uneval("消费组 lag 指标无数据")
			}
			if lagGroups == 0 {
				return ok("无 lag，无停滞风险", ev("lag_groups", 0))
			}
			n, _ := val(v, "stalled")
			e := ev("stalled_groups", n, "lag_groups", lagGroups)
			if n >= 1 {
				return crit(fmt.Sprintf("%.0f 个消费组完全停滞（lag>0 且 5min 消费速率为 0），消费端故障", n), e)
			}
			return ok("有 lag 但消费仍在推进", e)
		},
	},

	// ── ④ 资源磁盘（20 分）──────────────────────────────────────────────
	{
		Key: "disk_usage", Name: "日志目录使用率（全盘位取最差）", Dimension: DimResourceDisk, Weight: 12,
		Queries: []QuerySpec{
			{"usage", `max(kafka_log_dir_usage_ratio{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			u, has := val(v, "usage")
			if !has {
				return uneval("磁盘 gauge 无数据（broker<3.3 不支持 DescribeLogDirs v4，或 collector 未升级）")
			}
			e := ev("worst_usage_ratio", u, "warn", 0.8, "crit", 0.9)
			if u >= 0.9 {
				return crit(fmt.Sprintf("日志目录使用率 %.1f%%（≥90%%），写满风险", u*100), e)
			}
			if u >= 0.8 {
				return warn(fmt.Sprintf("日志目录使用率 %.1f%%（≥80%%），关注容量", u*100), e)
			}
			return ok(fmt.Sprintf("日志目录使用率 %.1f%%（<80%%）", u*100), e)
		},
	},
	{
		Key: "disk_trend", Name: "容量趋势（预计写满天数）", Dimension: DimResourceDisk, Weight: 4,
		Queries: []QuerySpec{
			{"deriv", `max(deriv(kafka_log_dir_usage_ratio{` + base + `}[7d]))`},
			{"days", `min(((1 - kafka_log_dir_usage_ratio{` + base + `}) / (deriv(kafka_log_dir_usage_ratio{` + base + `}[7d]) * 86400)) > 0)`},
		},
		Evaluate: func(v Values) Outcome {
			d, has := val(v, "deriv")
			if !has {
				return uneval("磁盘历史序列不足（新部署 gauge 需积累数据）")
			}
			if d <= 0 {
				return ok("使用率无增长趋势", ev("deriv_per_s", d))
			}
			days, hasDays := val(v, "days")
			if !hasDays {
				return crit("使用率已达/超 100%，无剩余容量", ev("deriv_per_s", d))
			}
			e := ev("days_until_full", days, "warn_days", 30, "crit_days", 7)
			if days < 7 {
				return crit(fmt.Sprintf("预计 %.1f 天后写满（<7 天），立即扩容/清理", days), e)
			}
			if days < 30 {
				return warn(fmt.Sprintf("预计 %.1f 天后写满（<30 天），规划扩容", days), e)
			}
			return ok(fmt.Sprintf("预计 %.1f 天后写满（≥30 天）", days), e)
		},
	},
	{
		Key: "leader_balance", Name: "Leader 均衡度", Dimension: DimResourceDisk, Weight: 2,
		Queries: []QuerySpec{
			{"ratio", `max(kafka_broker_leader_count{` + base + `}) / sum(kafka_broker_leader_count{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			r, has := val(v, "ratio")
			if !has {
				return uneval("broker leader 计数无数据")
			}
			e := ev("max_leader_share", r, "warn", 0.4, "crit", 0.6)
			if r > 0.6 {
				return crit(fmt.Sprintf("单 broker 承载 %.1f%% leader（>60%%），严重倾斜", r*100), e)
			}
			if r > 0.4 {
				return warn(fmt.Sprintf("单 broker 承载 %.1f%% leader（>40%%），建议再均衡", r*100), e)
			}
			return ok(fmt.Sprintf("leader 分布均衡（最大占比 %.1f%%）", r*100), e)
		},
	},
	{
		Key: "size_skew", Name: "分区体量倾斜（单 broker log size 占比）", Dimension: DimResourceDisk, Weight: 2,
		Queries: []QuerySpec{
			{"ratio", `max(sum by (broker_id) (kafka_log_log_size{` + base + `})) / sum(kafka_log_log_size{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			r, has := val(v, "ratio")
			if !has {
				return uneval("JMX log size 指标无数据")
			}
			e := ev("max_size_share", r, "warn", 0.4, "crit", 0.6)
			if r > 0.6 {
				return crit(fmt.Sprintf("单 broker 承载 %.1f%% 数据量（>60%%），磁盘压力集中", r*100), e)
			}
			if r > 0.4 {
				return warn(fmt.Sprintf("单 broker 承载 %.1f%% 数据量（>40%%）", r*100), e)
			}
			return ok(fmt.Sprintf("数据量分布均衡（最大占比 %.1f%%）", r*100), e)
		},
	},

	// ── ⑤ 性能与 Controller（10 分）─────────────────────────────────────
	{
		Key: "handler_idle", Name: "请求处理线程空闲率", Dimension: DimPerformance, Weight: 4,
		Queries: []QuerySpec{
			{"idle", `min(kafka_server_kafkarequesthandlerpool_requesthandleravgidle_percent{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			idle, has := val(v, "idle")
			if !has {
				return uneval("JMX 请求线程空闲率无数据")
			}
			e := ev("min_idle_ratio", idle, "warn", 0.3, "crit", 0.1)
			if idle < 0.1 {
				return crit(fmt.Sprintf("请求处理线程空闲率 %.1f%%（<10%%），处理能力饱和", idle*100), e)
			}
			if idle < 0.3 {
				return warn(fmt.Sprintf("请求处理线程空闲率 %.1f%%（<30%%），负载偏高", idle*100), e)
			}
			return ok(fmt.Sprintf("请求处理线程空闲率 %.1f%%", idle*100), e)
		},
	},
	{
		Key: "request_errors", Name: "请求错误率（Produce/Fetch 等）", Dimension: DimPerformance, Weight: 3,
		Queries: []QuerySpec{
			{"present", `count(kafka_network_requestmetrics_errors_total{` + base + `})`},
			{"errors", `sum(rate(kafka_network_requestmetrics_errors_total{` + base + `,error!~"NONE"}[5m]))`},
		},
		Evaluate: func(v Values) Outcome {
			_, has := val(v, "present")
			if !has {
				return uneval("JMX 请求错误指标无数据")
			}
			rate, _ := val(v, "errors") // 无错误序列=0
			e := ev("error_rate_per_s", rate, "warn", 0.0, "crit", 1.0)
			if rate > 1 {
				return crit(fmt.Sprintf("请求错误率 %.2f/s（>1/s），持续失败", rate), e)
			}
			if rate > 0 {
				return warn(fmt.Sprintf("请求错误率 %.3f/s（>0），存在失败请求", rate), e)
			}
			return ok("无请求错误", e)
		},
	},
	{
		Key: "controller_stability", Name: "Controller 稳定性（unclean 选举 / 事件队列）", Dimension: DimPerformance, Weight: 3, Veto: true,
		Queries: []QuerySpec{
			{"unclean", `sum(increase(kafka_controller_controllerstats_uncleanleaderelections_total{` + base + `}[24h]))`},
			{"queue_ms", `max(kafka_controller_controllereventmanager_eventqueuetimems{` + base + `})`},
		},
		Evaluate: func(v Values) Outcome {
			unclean, has := val(v, "unclean")
			queue, has2 := val(v, "queue_ms")
			if !has && !has2 {
				return uneval("JMX Controller 稳定性指标无数据")
			}
			e := ev("unclean_elections_24h", unclean, "event_queue_time_ms", queue, "warn_queue_ms", 5000)
			if unclean > 0 {
				return crit(fmt.Sprintf("24h 内 unclean leader 选举 %.0f 次，存在数据丢失【否决】", unclean), e)
			}
			if queue > 5000 {
				return warn(fmt.Sprintf("Controller 事件队列耗时 %.0fms（>5000ms），元数据操作积压", queue), e)
			}
			return ok("Controller 稳定（无 unclean 选举、队列正常）", e)
		},
	},
}

// TotalWeight 注册表总权重（应为 100）
func TotalWeight() float64 {
	sum := 0.0
	for _, it := range Items {
		sum += it.Weight
	}
	return sum
}
