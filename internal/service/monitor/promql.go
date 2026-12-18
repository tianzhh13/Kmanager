package monitor

// promql.go —— SDD monitor-optimization Task 1：PromQL 白名单注册表
// （REQ-B1 禁止任意 PromQL 透传 / REQ-B3 查询资源上限 / REQ-B4 标识符注入防护；design §2 D1、§3 D2）
//
// 边界承诺（design §12）：本文件只负责「key + args → 合法 PromQL」，无 IO、不触 VM、不做缓存。
// 渲染入口 BuildQuery(key, args) 供 Task 2 的 BatchQueryMetrics handler（prometheus.go，同包）调用。
//
// 模板来源（逐字誊写，前端只读）：
//   - ClusterOverview.tsx:148-183（26 条：即时 Admin 5 + 即时 JMX 12 + 范围 Admin 3 + 范围 JMX 6）
//   - BrokerMonitor.tsx:257-311（53 条：43 范围 + 10 即时卡；broker_id 过滤按 selectedBroker 两态拼入）
//   - TopicMonitor.tsx:126/168/175-179/187/192/262（10 条：topic/consumergroup 参数；:266 instant）
//
// 语义说明：
//   - 前端 q(id, defaultPromql) 无 override 时返回第二参数，注册表即采用该默认模板串；
//   - BrokerMonitor 的 brokerFilter = selectedBroker==='all' ? '' : ',broker_id="N"'
//     （BrokerMonitor.tsx:245），由模板内 {{if .broker}},broker_id="{{.broker}}"{{end}} 复刻，
//     'all' 模式（省略 broker 参数）渲染结果与前端拼接结果逐字一致；
//   - app="kmanager"、rate 窗口 [30s]、聚合函数（sum/max/count）、topic!~"__.*" 等正则
//     全部固定在模板内，不接受客户端传入（design §2 规则 1）；
//   - Kind 语义：KindRange=时间序列图（extractMultiSeries/extractErrorRate）；
//     KindInstant=前端以 instant:true 执行（TopicMonitor.tsx:266）；
//     KindBoth=窄窗口单值卡（extractInstantValue 消费，当前经 1 分钟 range 执行，
//     迁移后可走 instant，两种模式渲染串完全相同）。
//
// 已知与设计文档的偏差（按「模板实际出现」原则处理）：
//   - 前端三页模板中不存在 quantile 参数；request="Produce"/error!~"NONE" 为模板内固定
//     标签值而非客户端参数（BrokerMonitor.tsx:258-268）。故 ArgQuantile/ArgRequest/ArgError
//     类型按 design §2 保留定义但无 key 使用；ArgPartition 同理（max by (partition) 仅为分组）。
//
// key 消歧规则（design §3 契约：请求 items 的 id（results 键名）与 key（注册表查找键）分离）：
//   - 前端 id 全局唯一时，注册表 key 逐字沿用前端 id；
//   - 3 个 id 跨页同名且模板语义不同，无法共用一条定义：
//     bytesIn/bytesOut（ClusterOverview 为 sum(rate(...)) 集群聚合，BrokerMonitor 为
//     per-series rate + brokerFilter）、lag（BrokerMonitor=replicafetchermanager_maxlag，
//     TopicMonitor=consumergroup_lag）。统一加页面前缀消歧：
//     clusterOverview.bytesIn / clusterOverview.bytesOut / brokerMonitor.bytesIn /
//     brokerMonitor.bytesOut / brokerMonitor.lag / topicMonitor.lag。
//     前端迁移时保持 id="bytesIn" 等原值不变（results 键名零漂移），仅 key 字段带前缀。

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"text/template"
)

// ArgType 参数类型（design §2 D1）。
type ArgType int

const (
	ArgClusterID ArgType = iota // 集群 ID：必带，非负整数
	ArgBrokerID                 // broker ID：可选（'all' 聚合模式省略），非负整数
	ArgTopic                    // topic 名：白名单校验 + PromQL label 转义
	ArgGroup                    // consumergroup 名：白名单校验 + PromQL label 转义
	ArgPartition                // partition 号：非负整数（当前无模板使用，预留）
	ArgQuantile                 // 分位数（前端无此参数模板，预留）
	ArgRequest                  // request 标签（前端为模板内固定值，预留）
	ArgError                    // error 标签（前端为模板内固定值，预留）
)

// QueryKind 查询种类（design §2 D1）。
type QueryKind int

const (
	KindRange   QueryKind = iota // 范围查询（时间序列图）
	KindInstant                  // 即时查询（前端 instant:true，TopicMonitor.tsx:266）
	KindBoth                     // 两种模式渲染串相同（窄窗口单值卡）
)

// MetricDef 单条注册表定义（design §2 D1）。
type MetricDef struct {
	Key        string             // 沿用前端现有查询 id（逐字保真，不改大小写风格）
	Template   string             // text/template：{{.cluster}} {{.broker}} {{.topic}} {{.group}}
	Kind       QueryKind          // KindRange / KindInstant / KindBoth
	Args       map[string]ArgType // 允许的参数及其类型（未声明的参数一律 400）
	RateWindow string             // 模板内固定 rate 窗口（如 "30s"），不接受客户端传入；无 rate 为空
}

// Registry 白名单注册表：key → MetricDef（~90 条，来源见各分组注释）。
var Registry = map[string]MetricDef{
	// ─────────────────────────────────────────────────────────────────────────────
	// ClusterOverview.tsx:148-183（26 条）
	// 即时查询：AdminClient 指标（:150-154，始终查询）
	// ─────────────────────────────────────────────────────────────────────────────
	"topicPartitions": {
		Key:      "topicPartitions",
		Template: `sum(kafka_topic_partitions{app="kmanager",cluster_id="{{.cluster}}",topic!~"__.*"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"cgMemberCount": {
		Key:      "cgMemberCount",
		Template: `count(kafka_consumergroup_members{app="kmanager",cluster_id="{{.cluster}}",consumergroup!~"__.*"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"cgMemberTotal": {
		Key:      "cgMemberTotal",
		Template: `sum(kafka_consumergroup_members{app="kmanager",cluster_id="{{.cluster}}",consumergroup!~"__.*"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"isrTotal": {
		Key:      "isrTotal",
		Template: `sum(kafka_topic_partition_in_sync_replica{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	// 兜底序列语义保留（design §2 规则 5）：absent()/vector() 复杂表达式原样进模板
	"nonPreferred": {
		Key:      "nonPreferred",
		Template: `(count(kafka_topic_partition_leader_is_preferred{app="kmanager",cluster_id="{{.cluster}}"}<1)or vector(0))and(count(kafka_topic_partition_leader_is_preferred{app="kmanager",cluster_id="{{.cluster}}"})>0)or(absent(kafka_topic_partition_leader_is_preferred{app="kmanager",cluster_id="{{.cluster}}"})and vector(-1))`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// ClusterOverview.tsx 即时查询：JMX 指标（:157-168，仅 JMX Exporter 可用时才查）
	// ─────────────────────────────────────────────────────────────────────────────
	"activeBroker": {
		Key:      "activeBroker",
		Template: `max(kafka_controller_kafkacontroller_activebrokercount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"fencedBroker": {
		Key:      "fencedBroker",
		Template: `max(kafka_controller_kafkacontroller_fencedbrokercount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"globalPartition": {
		Key:      "globalPartition",
		Template: `max(kafka_controller_kafkacontroller_globalpartitioncount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"globalTopic": {
		Key:      "globalTopic",
		Template: `max(kafka_controller_kafkacontroller_globaltopiccount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"replicaImbalance": {
		Key:      "replicaImbalance",
		Template: `max(kafka_controller_kafkacontroller_preferredreplicaimbalancecount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"offlinePartitions": {
		Key:      "offlinePartitions",
		Template: `max(kafka_controller_kafkacontroller_offlinepartitionscount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"activeController": {
		Key:      "activeController",
		Template: `max(kafka_controller_kafkacontroller_activecontrollercount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"offlineLogDirCount": {
		Key:      "offlineLogDirCount",
		Template: `max(kafka_log_logmanager_offlinelogdirectorycount{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"logDirOffline": {
		Key:      "logDirOffline",
		Template: `max(kafka_log_logmanager_logdirectoryoffline{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"invalidMagic": {
		Key:      "invalidMagic",
		Template: `sum(kafka_server_brokertopicmetrics_invalidmagicnumberrecords_total{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"invalidCrc": {
		Key:      "invalidCrc",
		Template: `sum(kafka_server_brokertopicmetrics_invalidmessagecrcrecords_total{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	"invalidOffset": {
		Key:      "invalidOffset",
		Template: `sum(kafka_server_brokertopicmetrics_invalidoffsetorsequencerecords_total{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// ClusterOverview.tsx 范围查询：AdminClient 指标（:171-173，始终查询）
	// ─────────────────────────────────────────────────────────────────────────────
	"produceRate": {
		Key:        "produceRate",
		Template:   `sum(rate(kafka_topic_partition_current_offset{app="kmanager",cluster_id="{{.cluster}}",topic!~"__.*"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},
	"consumeRate": {
		Key:        "consumeRate",
		Template:   `sum(rate(kafka_consumergroup_current_offset{app="kmanager",cluster_id="{{.cluster}}"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},
	"lagTrend": {
		Key:      "lagTrend",
		Template: `sum(kafka_consumergroup_lag_sum{app="kmanager",cluster_id="{{.cluster}}"})`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// ClusterOverview.tsx 范围查询：JMX 指标（:176-181，仅 JMX Exporter 可用时才查）
	// ─────────────────────────────────────────────────────────────────────────────
	// 前端原 id "bytesIn"（:176）；与 BrokerMonitor 同名，注册表加页面前缀消歧（见文件头规则）
	"clusterOverview.bytesIn": {
		Key:        "clusterOverview.bytesIn",
		Template:   `sum(rate(kafka_server_brokertopicmetrics_bytesin_total{app="kmanager",cluster_id="{{.cluster}}"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},
	// 前端原 id "bytesOut"（:177）；与 BrokerMonitor 同名，注册表加页面前缀消歧
	"clusterOverview.bytesOut": {
		Key:        "clusterOverview.bytesOut",
		Template:   `sum(rate(kafka_server_brokertopicmetrics_bytesout_total{app="kmanager",cluster_id="{{.cluster}}"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},
	"bytesRejected": {
		Key:        "bytesRejected",
		Template:   `sum(rate(kafka_server_brokertopicmetrics_bytesrejected_total{app="kmanager",cluster_id="{{.cluster}}"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},
	"failedProduce": {
		Key:        "failedProduce",
		Template:   `sum(rate(kafka_server_brokertopicmetrics_failedproducerequests_total{app="kmanager",cluster_id="{{.cluster}}"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},
	"failedFetch": {
		Key:        "failedFetch",
		Template:   `sum(rate(kafka_server_brokertopicmetrics_failedfetchrequests_total{app="kmanager",cluster_id="{{.cluster}}"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},
	"messagesIn": {
		Key:        "messagesIn",
		Template:   `sum(rate(kafka_server_brokertopicmetrics_messagesin_total{app="kmanager",cluster_id="{{.cluster}}"}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID},
		RateWindow: "30s",
	},

	// ─────────────────────────────────────────────────────────────────────────────
	// BrokerMonitor.tsx:257-311（53 条，均支持 per-broker broker_id 过滤两态）
	// 请求延迟组（:258-267，request="Produce"/"FetchConsumer"/"FetchFollower" 为模板固定值）
	// ─────────────────────────────────────────────────────────────────────────────
	"pro": {
		Key:      "pro",
		Template: `kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="{{.cluster}}",request="Produce"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"fetch": {
		Key:      "fetch",
		Template: `kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="{{.cluster}}",request="FetchConsumer"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"follower": {
		Key:      "follower",
		Template: `kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="{{.cluster}}",request="FetchFollower"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 前端原 id "lag"（:261，副本同步 Lag）；与 TopicMonitor 同名，注册表加页面前缀消歧
	"brokerMonitor.lag": {
		Key:      "brokerMonitor.lag",
		Template: `kafka_server_replicafetchermanager_maxlag{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 前端原 id "bytesIn"（:262）；与 ClusterOverview 同名，注册表加页面前缀消歧
	"brokerMonitor.bytesIn": {
		Key:        "brokerMonitor.bytesIn",
		Template:   `rate(kafka_server_brokertopicmetrics_bytesin_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	// 前端原 id "bytesOut"（:263）；与 ClusterOverview 同名，注册表加页面前缀消歧
	"brokerMonitor.bytesOut": {
		Key:        "brokerMonitor.bytesOut",
		Template:   `rate(kafka_server_brokertopicmetrics_bytesout_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	// 磁盘容量（方案 B，2026-12-18）：collector 远程 DescribeLogDirs v4（Kafka>=3.3）上报的 gauge。
	// 多数据盘场景：每 broker 每 log.dir 一条序列（broker_id+path 双标签），前端按双标签分组逐盘展示。
	// 老版本 broker 无此序列 → 前端显示「未采集」提示，巡检侧标未评估。
	"brokerMonitor.diskUsage": {
		Key:      "brokerMonitor.diskUsage",
		Template: `kafka_log_dir_usage_ratio{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"brokerMonitor.diskTotal": {
		Key:      "brokerMonitor.diskTotal",
		Template: `kafka_log_dir_total_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"brokerMonitor.diskUsable": {
		Key:      "brokerMonitor.diskUsable",
		Template: `kafka_log_dir_usable_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"queueTime": {
		Key:      "queueTime",
		Template: `kafka_network_requestmetrics_requestqueuetimems{app="kmanager",cluster_id="{{.cluster}}",request="Produce"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"localTime": {
		Key:      "localTime",
		Template: `kafka_network_requestmetrics_localtimems{app="kmanager",cluster_id="{{.cluster}}",request="Produce"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"remoteTime": {
		Key:      "remoteTime",
		Template: `kafka_network_requestmetrics_remotetimems{app="kmanager",cluster_id="{{.cluster}}",request="FetchConsumer"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"throttleTime": {
		Key:      "throttleTime",
		Template: `kafka_network_requestmetrics_throttletimems{app="kmanager",cluster_id="{{.cluster}}",request="Produce"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// request/error 标签分组序列（extractErrorRate 按 request/error 分组消费，metrics.ts:158）
	"errors": {
		Key:        "errors",
		Template:   `sum by (request, error) (rate(kafka_network_requestmetrics_errors_total{app="kmanager",cluster_id="{{.cluster}}",error!~"NONE"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s]))`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// BrokerMonitor.tsx 复制/迁移/ISR 组（:269-281）
	// ─────────────────────────────────────────────────────────────────────────────
	"replIn": {
		Key:        "replIn",
		Template:   `rate(kafka_server_brokertopicmetrics_replicationbytesin_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"replOut": {
		Key:        "replOut",
		Template:   `rate(kafka_server_brokertopicmetrics_replicationbytesout_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"reassignIn": {
		Key:        "reassignIn",
		Template:   `rate(kafka_server_brokertopicmetrics_reassignmentbytesin_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"reassignOut": {
		Key:        "reassignOut",
		Template:   `rate(kafka_server_brokertopicmetrics_reassignmentbytesout_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"isrShrinks": {
		Key:        "isrShrinks",
		Template:   `rate(kafka_server_replicamanager_isrshrinks_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"isrExpands": {
		Key:        "isrExpands",
		Template:   `rate(kafka_server_replicamanager_isrexpands_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"responseQueue": {
		Key:      "responseQueue",
		Template: `kafka_network_requestchannel_responsequeuesize{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"handlerIdle": {
		Key:      "handlerIdle",
		Template: `kafka_server_kafkarequesthandlerpool_requesthandleravgidle_percent{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"networkIdle": {
		Key:      "networkIdle",
		Template: `kafka_network_socketserver_networkprocessoravgidlepercent{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"diskRead": {
		Key:        "diskRead",
		Template:   `rate(kafka_server_kafkaserver_linux_disk_read_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"diskWrite": {
		Key:        "diskWrite",
		Template:   `rate(kafka_server_kafkaserver_linux_disk_write_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	// 即时卡（:280 instantQuery，extractInstantValue 消费）
	"isrFailed": {
		Key:      "isrFailed",
		Template: `sum(kafka_server_replicamanager_failedisrupdates_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"ctrlEventQueue": {
		Key:      "ctrlEventQueue",
		Template: `kafka_controller_controllereventmanager_eventqueuetimems{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:282）
	"uncleanLeader": {
		Key:      "uncleanLeader",
		Template: `sum(kafka_controller_controllerstats_uncleanleaderelections_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// BrokerMonitor.tsx Purgatory/Fetcher 组（:283-288）
	// ─────────────────────────────────────────────────────────────────────────────
	"delayedOps": {
		Key:      "delayedOps",
		Template: `kafka_server_delayedoperationpurgatory_numdelayedoperations{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"purgatory": {
		Key:      "purgatory",
		Template: `kafka_server_delayedoperationpurgatory_purgatorysize{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:285）
	"fetchExpires": {
		Key:      "fetchExpires",
		Template: `sum(kafka_server_delayedfetchmetrics_expires_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"minFetch": {
		Key:      "minFetch",
		Template: `kafka_server_replicafetchermanager_minfetchrate{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:287）
	"failedParts": {
		Key:      "failedParts",
		Template: `max(kafka_server_replicafetchermanager_failedpartitionscount{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:288）
	"deadThreads": {
		Key:      "deadThreads",
		Template: `max(kafka_server_replicafetchermanager_deadthreadcount{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// BrokerMonitor.tsx 日志/进程组（:289-295）
	// ─────────────────────────────────────────────────────────────────────────────
	"logFlush": {
		Key:      "logFlush",
		Template: `kafka_log_logflushstats_logflushrateandtimems{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"cpu": {
		Key:        "cpu",
		Template:   `rate(process_cpu_seconds_total{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
		RateWindow: "30s",
	},
	"resMem": {
		Key:      "resMem",
		Template: `process_resident_memory_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"virtMem": {
		Key:      "virtMem",
		Template: `process_virtual_memory_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:293）
	"procStart": {
		Key:      "procStart",
		Template: `max(process_start_time_seconds{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:294）
	"maxFds": {
		Key:      "maxFds",
		Template: `max(process_max_fds{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"openFds": {
		Key:      "openFds",
		Template: `process_open_fds{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// BrokerMonitor.tsx Log Cleaner 组（:296-304）
	// ─────────────────────────────────────────────────────────────────────────────
	"cleanerDirty": {
		Key:      "cleanerDirty",
		Template: `kafka_log_logcleanermanager_max_dirty_percent{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"cleanerSince": {
		Key:      "cleanerSince",
		Template: `kafka_log_logcleanermanager_time_since_last_run_ms{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"cleanerBytes": {
		Key:      "cleanerBytes",
		Template: `kafka_log_logcleanermanager_uncleanable_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:299）
	"cleanerParts": {
		Key:      "cleanerParts",
		Template: `max(kafka_log_logcleanermanager_uncleanable_partitions_count{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"cleanerRecopy": {
		Key:      "cleanerRecopy",
		Template: `kafka_log_logcleaner_cleaner_recopy_percent{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:301）
	"cleanerDead": {
		Key:      "cleanerDead",
		Template: `max(kafka_log_logcleaner_deadthreadcount{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"cleanerBuf": {
		Key:      "cleanerBuf",
		Template: `kafka_log_logcleaner_max_buffer_utilization_percent{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"cleanerClean": {
		Key:      "cleanerClean",
		Template: `kafka_log_logcleaner_max_clean_time_secs{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"cleanerCompact": {
		Key:      "cleanerCompact",
		Template: `kafka_log_logcleaner_max_compaction_delay_secs{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// ─────────────────────────────────────────────────────────────────────────────
	// BrokerMonitor.tsx JVM 组（:305-310）
	// ─────────────────────────────────────────────────────────────────────────────
	"jvmGc": {
		Key:      "jvmGc",
		Template: `jvm_gc_collection_seconds_sum{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"jvmGcCount": {
		Key:      "jvmGcCount",
		Template: `jvm_gc_collection_seconds_count{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"jvmMem": {
		Key:      "jvmMem",
		Template: `jvm_memory_pool_collection_used_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"jvmThreads": {
		Key:      "jvmThreads",
		Template: `jvm_threads_current{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	// 即时卡（:309）
	"jvmDead": {
		Key:      "jvmDead",
		Template: `max(jvm_threads_deadlocked{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},
	"jvmBuf": {
		Key:      "jvmBuf",
		Template: `jvm_buffer_pool_used_bytes{app="kmanager",cluster_id="{{.cluster}}"{{if .broker}},broker_id="{{.broker}}"{{end}}}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "broker": ArgBrokerID},
	},

	// ─────────────────────────────────────────────────────────────────────────────
	// TopicMonitor.tsx（10 条，key 逐字沿用前端 snake_case id）
	// ─────────────────────────────────────────────────────────────────────────────
	// VM 兜底查询（TopicMonitor.tsx:126，后端无 topic 列表时遍历序列名；窄窗口执行）
	"topic_list": {
		Key:      "topic_list",
		Template: `kafka_topic_partitions{app="kmanager",cluster_id="{{.cluster}}"}`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID},
	},
	// TopicMonitor.tsx:168（默认查询，range）
	"produce_rate": {
		Key:        "produce_rate",
		Template:   `rate(kafka_topic_partition_current_offset{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}"}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic},
		RateWindow: "30s",
	},
	// TopicMonitor.tsx:175-179（仅 JMX 可用时追加，range）
	"log_size": {
		Key:      "log_size",
		Template: `max by (partition) (kafka_log_log_size{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}"})`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic},
	},
	"log_end_offset": {
		Key:      "log_end_offset",
		Template: `max by (partition) (kafka_log_log_logendoffset{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}"})`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic},
	},
	"isr_count": {
		Key:      "isr_count",
		Template: `max by (partition) (kafka_cluster_partition_insyncreplicascount{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}"})`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic},
	},
	"replica_count": {
		Key:      "replica_count",
		Template: `max by (partition) (kafka_cluster_partition_replicascount{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}"})`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic},
	},
	// 按范围窗口执行、以单值消费（extractInstantValue，TopicMonitor.tsx:226）
	"under_replicated": {
		Key:      "under_replicated",
		Template: `sum(kafka_cluster_partition_underreplicated{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}"})`,
		Kind:     KindBoth,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic},
	},
	// TopicMonitor.tsx:187（选中消费组时追加，range）
	"consume_rate": {
		Key:        "consume_rate",
		Template:   `rate(kafka_consumergroup_current_offset{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}",consumergroup="{{.group}}"}[30s])`,
		Kind:       KindRange,
		Args:       map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic, "group": ArgGroup},
		RateWindow: "30s",
	},
	// TopicMonitor.tsx:192（选中消费组时追加，range）；前端原 id "lag"，与 BrokerMonitor 同名，加页面前缀消歧
	"topicMonitor.lag": {
		Key:      "topicMonitor.lag",
		Template: `kafka_consumergroup_lag{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}",consumergroup="{{.group}}"}`,
		Kind:     KindRange,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic, "group": ArgGroup},
	},
	// TopicMonitor.tsx:262-266（唯一 instant:true 的 key；按消费组分组求和）
	"cg_lags": {
		Key:      "cg_lags",
		Template: `sum(kafka_consumergroup_lag_sum{app="kmanager",cluster_id="{{.cluster}}",topic="{{.topic}}"}) by (consumergroup)`,
		Kind:     KindInstant,
		Args:     map[string]ArgType{"cluster": ArgClusterID, "topic": ArgTopic},
	},
}

// compiledPromQLTemplates 注册表模板的预编译缓存（模板为静态内容，启动期确定；
// 语法错误会在 go test 阶段以 panic 暴露，杜绝线上解析失败）。
var compiledPromQLTemplates = compileRegistryTemplates()

func compileRegistryTemplates() map[string]*template.Template {
	m := make(map[string]*template.Template, len(Registry))
	for key, def := range Registry {
		m[key] = template.Must(template.New(key).Parse(def.Template))
	}
	return m
}

// BuildQuery 渲染注册表查询（design §2 D1 渲染入口，签名与 design §3 契约一致，
// 供 Task 2 的 BatchQueryMetrics handler 调用）。
// 校验链：key 必须注册 → 已声明参数按类型校验/转义（未声明参数忽略）→ 必填参数齐全 → 渲染。
// 任一步失败返回 error（handler 侧映射 HTTP 400）。
func BuildQuery(key string, args map[string]string) (string, error) {
	def, ok := Registry[key]
	if !ok {
		return "", fmt.Errorf("未注册的 metric key: %q", key)
	}

	rendered := make(map[string]string, len(args))
	for name, value := range args {
		argType, allowed := def.Args[name]
		if !allowed {
			// 未声明参数直接忽略：模板不引用即无注入面（页面可传统一参数包）。
			continue
		}
		out, err := renderArg(name, argType, value)
		if err != nil {
			return "", fmt.Errorf("key %q 参数 %q 非法: %w", key, name, err)
		}
		rendered[name] = out
	}

	for name, argType := range def.Args {
		if _, present := rendered[name]; present {
			continue
		}
		if isOptionalArg(argType) {
			continue
		}
		return "", fmt.Errorf("key %q 缺少必填参数 %q", key, name)
	}

	tpl, ok := compiledPromQLTemplates[key]
	if !ok {
		return "", fmt.Errorf("key %q 模板未编译", key)
	}
	var sb strings.Builder
	if err := tpl.Execute(&sb, rendered); err != nil {
		return "", fmt.Errorf("key %q 模板渲染失败: %w", key, err)
	}
	return sb.String(), nil
}

// isOptionalArg 可选参数仅 broker（前端 'all' 聚合模式省略 broker_id 过滤，BrokerMonitor.tsx:245）；
// 其余声明参数（cluster/topic/group/partition 等）一律必填。
func isOptionalArg(argType ArgType) bool {
	return argType == ArgBrokerID
}

// renderArg 按参数类型完成「校验 + 转义」：
//   - 数值类（cluster/broker/partition）：仅非负整数字符串，原样进入模板（无注入面）；
//   - 字符串类（topic/group）：白名单校验先行（非法即 400，REQ-B4），再过 escapePromQLLabel
//     作为纵深防御（白名单字符集与可转义字符集不相交，两步顺序不影响结果）；
//   - quantile/request/error：当前无模板使用，保留最小校验语义。
func renderArg(name string, argType ArgType, value string) (string, error) {
	switch argType {
	case ArgClusterID, ArgBrokerID, ArgPartition:
		if err := validateIntID(name, value); err != nil {
			return "", err
		}
		return value, nil
	case ArgTopic:
		if err := validateTopicName(value); err != nil {
			return "", err
		}
		return escapePromQLLabel(value), nil
	case ArgGroup:
		if err := validateGroupName(value); err != nil {
			return "", err
		}
		return escapePromQLLabel(value), nil
	case ArgQuantile:
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || f < 0 || f > 1 {
			return "", fmt.Errorf("quantile 必须为 [0,1] 内的数值，得到 %q", value)
		}
		return value, nil
	case ArgRequest, ArgError:
		if value == "" {
			return "", fmt.Errorf("%s 不能为空", name)
		}
		return escapePromQLLabel(value), nil
	default:
		return "", fmt.Errorf("未知参数类型 %v", argType)
	}
}

// escapePromQLLabel PromQL label 值转义（REQ-B4）：\ → \\、" → \"、换行 → \n。
// 注：PromQL 字符串字面量不把 $ 视为特殊字符，转义 $ 反而会改变语义，故不转义；
// strings.NewReplacer 单趟扫描，天然避免二次转义。
func escapePromQLLabel(s string) string {
	return strings.NewReplacer(
		`\`, `\\`,
		`"`, `\"`,
		"\n", `\n`,
	).Replace(s)
}

var (
	// promQLIdentifierPattern topic/group 白名单字符集（design §2 规则 2）
	promQLIdentifierPattern = regexp.MustCompile(`^[a-zA-Z0-9._\-]+$`)
	// promQLIntPattern 非负整数字符串（cluster/broker/partition）
	promQLIntPattern = regexp.MustCompile(`^\d+$`)
	// promQLStepPattern step 白名单（REQ-B3）
	promQLStepPattern = regexp.MustCompile(`^(\d+)(s|m|h|d)$`)
)

const (
	maxTopicNameLength = 249
	maxGroupNameLength = 200
	minStepSeconds     = 10
)

// validateTopicName topic 名白名单：[a-zA-Z0-9._\-]，长度 ≤249（design §2 规则 2）。
func validateTopicName(name string) error {
	return validateIdentifier("topic", name, maxTopicNameLength)
}

// validateGroupName 消费组名白名单：[a-zA-Z0-9._\-]，长度 ≤200（design §2 规则 2）。
func validateGroupName(name string) error {
	return validateIdentifier("consumergroup", name, maxGroupNameLength)
}

func validateIdentifier(kind, name string, maxLen int) error {
	if name == "" {
		return fmt.Errorf("%s 不能为空", kind)
	}
	if len(name) > maxLen {
		return fmt.Errorf("%s 长度 %d 超过上限 %d", kind, len(name), maxLen)
	}
	if !promQLIdentifierPattern.MatchString(name) {
		return fmt.Errorf("%s 含非法字符（仅允许 [a-zA-Z0-9._-]）: %q", kind, name)
	}
	return nil
}

// validateIntID 数值参数校验：仅接受非负整数字符串（design §2 规则 3）。
func validateIntID(kind, value string) error {
	if !promQLIntPattern.MatchString(value) {
		return fmt.Errorf("%s 仅接受非负整数，得到 %q", kind, value)
	}
	if _, err := strconv.ParseInt(value, 10, 64); err != nil {
		return fmt.Errorf("%s 超出整数范围: %q", kind, value)
	}
	return nil
}

// StepSeconds 校验并返回 step 对应的秒数（REQ-B3：batch-query 点数上限计算用）。
func StepSeconds(step string) (int64, error) {
	m := promQLStepPattern.FindStringSubmatch(step)
	if m == nil {
		return 0, fmt.Errorf("step 仅允许 ^\\d+(s|m|h|d)$，得到 %q", step)
	}
	n, err := strconv.ParseInt(m[1], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("step 数值超出范围: %q", step)
	}
	var unitSeconds int64 = 1
	switch m[2] {
	case "m":
		unitSeconds = 60
	case "h":
		unitSeconds = 3600
	case "d":
		unitSeconds = 86400
	}
	if n > (1<<62)/unitSeconds {
		return 0, fmt.Errorf("step 数值超出范围: %q", step)
	}
	secs := n * unitSeconds
	if secs < minStepSeconds {
		return 0, fmt.Errorf("step 至少 %ds，得到 %q", minStepSeconds, step)
	}
	return secs, nil
}

// validateStep step 白名单 ^\d+(s|m|h|d)$ 且 ≥10s（REQ-B3；供 Task 2 handler 复用）。
func validateStep(step string) error {
	_, err := StepSeconds(step)
	return err
}

// metricNameInTemplatePattern 提取模板内 PromQL 引用的首个指标名（指标名后紧跟 '{'）。
var metricNameInTemplatePattern = regexp.MustCompile(`([a-zA-Z_:][a-zA-Z0-9_:]*)\{`)

// ExtractMetricNames 返回注册表 key → 模板引用的指标名映射（供采集侧名字覆盖诊断，
// 诊断逻辑见 jmx_diag.go——本文件保持「纯渲染」边界承诺）。
func ExtractMetricNames() map[string]string {
	names := make(map[string]string, len(Registry))
	for key, def := range Registry {
		if m := metricNameInTemplatePattern.FindStringSubmatch(def.Template); len(m) == 2 {
			names[key] = m[1]
		}
	}
	return names
}
