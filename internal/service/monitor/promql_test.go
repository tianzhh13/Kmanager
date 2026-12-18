package monitor

// promql_test.go —— SDD monitor-optimization Task 1 注册表测试（TDD 先行）。
// 覆盖（对应 REQ-B1/B3/B4 验收 + tasks.md Task 1.1~1.5）：
//   1. 全部 key 以代表参数渲染成功（含 'all' 无 broker 模式）；
//   2. escapePromQLLabel 转义（\ " \n $）；
//   3. topic/group 白名单与长度校验、step 白名单（≥10s）校验；
//   4. 未知 key / 未声明参数 / 缺参 / 非法参数 → error（HTTP 400 语义）；
//   5. BrokerMonitor request/error 标签分组模板 + broker 过滤多参数组合；
//   6. Task 1.5 等价性抽样：注册表渲染结果与前端模板串逐字 diff。

import (
	"strings"
	"testing"
)

// 渲染用代表参数（均为合法值：整数 cluster/broker、白名单内 topic/group）。
const (
	eqCluster = "3"
	eqBroker  = "2"
	eqTopic   = "test.topic-1"
	eqGroup   = "group-1"
)

// fullArgs 按 def.Args 生成代表参数（broker 模式）。
func fullArgs(def MetricDef) map[string]string {
	args := map[string]string{"cluster": eqCluster}
	if _, ok := def.Args["broker"]; ok {
		args["broker"] = eqBroker
	}
	if _, ok := def.Args["topic"]; ok {
		args["topic"] = eqTopic
	}
	if _, ok := def.Args["group"]; ok {
		args["group"] = eqGroup
	}
	return args
}

// requiredOnlyArgs 只保留非可选参数（BM 的 broker 省略 → 前端 'all' 聚合模式）。
func requiredOnlyArgs(def MetricDef) map[string]string {
	args := make(map[string]string)
	for name, at := range def.Args {
		if isOptionalArg(at) {
			continue
		}
		args[name] = map[string]string{"cluster": eqCluster, "topic": eqTopic, "group": eqGroup}[name]
	}
	return args
}

// TestPromQLRegistryRenderAll REQ-B1 验收：注册表覆盖全部 key 均可渲染。
func TestPromQLRegistryRenderAll(t *testing.T) {
	const (
		wantCO = 26 // ClusterOverview.tsx:148-183
		wantBM = 56 // BrokerMonitor.tsx:257-311（53）+ 磁盘容量 3 key（方案 B，2026-12-18）
		wantTM = 10 // TopicMonitor.tsx:126-266
	)
	if len(Registry) != wantCO+wantBM+wantTM {
		t.Fatalf("Registry key 数 = %d, 期望 %d（CO %d + BM %d + TM %d）",
			len(Registry), wantCO+wantBM+wantTM, wantCO, wantBM, wantTM)
	}
	for key, def := range Registry {
		if def.Key != key {
			t.Errorf("key %q 与 MetricDef.Key %q 不一致", key, def.Key)
		}
		if _, ok := def.Args["cluster"]; !ok {
			t.Errorf("key %q 缺少必带参数 cluster", key)
		}
		switch def.Kind {
		case KindRange, KindInstant, KindBoth:
		default:
			t.Errorf("key %q Kind 非法: %v", key, def.Kind)
		}
		// 带全部代表参数（broker 过滤模式）
		got, err := BuildQuery(key, fullArgs(def))
		if err != nil {
			t.Errorf("key %q 渲染失败(broker 模式): %v", key, err)
			continue
		}
		assertRendered(t, key, got)
		// 仅必填参数（broker 省略 = 前端 'all' 模式）
		gotAll, err := BuildQuery(key, requiredOnlyArgs(def))
		if err != nil {
			t.Errorf("key %q 渲染失败(all 模式): %v", key, err)
			continue
		}
		assertRendered(t, key, gotAll)
		if _, hasBroker := def.Args["broker"]; hasBroker && strings.Contains(gotAll, "broker_id") {
			t.Errorf("key %q all 模式不应出现 broker_id 过滤: %s", key, gotAll)
		}
		// rate 窗口元数据一致性：模板内 rate(...) 一律固定 [30s]，不接受客户端传入
		if strings.Contains(def.Template, "rate(") {
			if def.RateWindow != "30s" || !strings.Contains(got, "[30s]") {
				t.Errorf("key %q rate 窗口元数据与模板不一致 (RateWindow=%q)", key, def.RateWindow)
			}
		} else if def.RateWindow != "" {
			t.Errorf("key %q 无 rate( 却声明 RateWindow=%q", key, def.RateWindow)
		}
	}
}

func assertRendered(t *testing.T, key, got string) {
	t.Helper()
	if got == "" {
		t.Errorf("key %q 渲染结果为空", key)
	}
	if strings.Contains(got, "{{") {
		t.Errorf("key %q 渲染残留模板占位符: %s", key, got)
	}
	if !strings.Contains(got, `app="kmanager"`) {
		t.Errorf("key %q 缺少模板固定 app=\"kmanager\" 标签: %s", key, got)
	}
}

// TestPromQLDiskKeys 磁盘容量 3 key（方案 B）：双态渲染 + 指标名逐字校验。
// 多数据盘场景依赖 broker_id+path 双标签序列原样返回，模板不得加聚合函数。
func TestPromQLDiskKeys(t *testing.T) {
	cases := map[string]string{
		"brokerMonitor.diskUsage":  "kafka_log_dir_usage_ratio",
		"brokerMonitor.diskTotal":  "kafka_log_dir_total_bytes",
		"brokerMonitor.diskUsable": "kafka_log_dir_usable_bytes",
	}
	for key, metric := range cases {
		def, ok := Registry[key]
		if !ok {
			t.Fatalf("缺少磁盘 key %q", key)
		}
		got, err := BuildQuery(key, fullArgs(def))
		if err != nil {
			t.Fatalf("key %q broker 模式渲染失败: %v", key, err)
		}
		want := metric + `{app="kmanager",cluster_id="3",broker_id="2"}`
		if got != want {
			t.Errorf("key %q broker 模式 = %s, want %s", key, got, want)
		}
		gotAll, err := BuildQuery(key, requiredOnlyArgs(def))
		if err != nil {
			t.Fatalf("key %q all 模式渲染失败: %v", key, err)
		}
		wantAll := metric + `{app="kmanager",cluster_id="3"}`
		if gotAll != wantAll {
			t.Errorf("key %q all 模式 = %s, want %s", key, gotAll, wantAll)
		}
	}
}

// TestPromQLEscapePromQLLabel REQ-B4：label 值转义 \ " \n（$ 非 PromQL 特殊字符，不转义）。
func TestPromQLEscapePromQLLabel(t *testing.T) {
	cases := []struct{ in, want string }{
		{"plain.topic-1", "plain.topic-1"},
		{`a"b`, `a\"b`},
		{`a\b`, `a\\b`},
		{"a\nb", `a\nb`},
		{"a$b", `a$b`},
		{`\`, `\\`},
		{`"`, `\"`},
		{"\n", `\n`},
		{"$", `$`},
		// 组合：反斜杠+换行+引号+$，单趟替换不产生二次转义
		{`\n"$`, `\\n\"$`},
	}
	for _, c := range cases {
		if got := escapePromQLLabel(c.in); got != c.want {
			t.Errorf("escapePromQLLabel(%q) = %q, 期望 %q", c.in, got, c.want)
		}
	}
}

// TestPromQLValidateTopicName REQ-B4：topic 白名单 [a-zA-Z0-9._-]，长度 ≤249。
func TestPromQLValidateTopicName(t *testing.T) {
	valid := []string{
		"foo.bar-1", "a", "__consumer_offsets", "T0pic_Name.2",
		strings.Repeat("a", 249), // 边界：249 合法
	}
	for _, s := range valid {
		if err := validateTopicName(s); err != nil {
			t.Errorf("validateTopicName(%q) 应通过, 得到 %v", s, err)
		}
	}
	invalid := []string{
		"", "bad name", "t$pic", "中文topic", "t/pic", "t:pic",
		`bad"quote`, `bad\slash`, "bad\nline", strings.Repeat("a", 250), // 超长
	}
	for _, s := range invalid {
		if err := validateTopicName(s); err == nil {
			t.Errorf("validateTopicName(%q) 应拒绝", s)
		}
	}
}

// TestPromQLValidateGroupName group 白名单同字符集，长度 ≤200。
func TestPromQLValidateGroupName(t *testing.T) {
	valid := []string{"group-1", "my.group_2", strings.Repeat("g", 200)}
	for _, s := range valid {
		if err := validateGroupName(s); err != nil {
			t.Errorf("validateGroupName(%q) 应通过, 得到 %v", s, err)
		}
	}
	invalid := []string{"", "g/1", "g 1", "g$1", strings.Repeat("g", 201)}
	for _, s := range invalid {
		if err := validateGroupName(s); err == nil {
			t.Errorf("validateGroupName(%q) 应拒绝", s)
		}
	}
}

// TestPromQLValidateStep REQ-B3：step 白名单 ^\d+(s|m|h|d)$ 且 ≥10s。
func TestPromQLValidateStep(t *testing.T) {
	valid := []string{"10s", "30s", "60s", "1m", "2m", "10m", "1h", "1d"}
	for _, s := range valid {
		if err := validateStep(s); err != nil {
			t.Errorf("validateStep(%q) 应通过, 得到 %v", s, err)
		}
	}
	invalid := []string{"9s", "0s", "5s", "1x", "s", "10S", "-1m", "1.5m", "", "10", "10w", "1m30s", "1 s"}
	for _, s := range invalid {
		if err := validateStep(s); err == nil {
			t.Errorf("validateStep(%q) 应拒绝", s)
		}
	}
}

// TestPromQLValidateIntID 数值参数校验：cluster/broker/partition 仅整数。
func TestPromQLValidateIntID(t *testing.T) {
	for _, s := range []string{"0", "1", "3", "42", "999"} {
		if err := validateIntID("cluster", s); err != nil {
			t.Errorf("validateIntID(cluster=%q) 应通过, 得到 %v", s, err)
		}
	}
	for _, s := range []string{"", "abc", "1.5", "-3", "+3", " 3", "3 ", "0x1", "１"} {
		if err := validateIntID("cluster", s); err == nil {
			t.Errorf("validateIntID(cluster=%q) 应拒绝", s)
		}
	}
}

// TestPromQLBuildQuery400 REQ-B1：非法请求返回 error（handler 侧映射 400）。
func TestPromQLBuildQuery400(t *testing.T) {
	cases := []struct {
		name string
		key  string
		args map[string]string
	}{
		{"未知 key", "noSuchMetric", map[string]string{"cluster": eqCluster}},
		{"缺少 cluster", "produceRate", nil},
		{"缺少 cluster(BM)", "pro", map[string]string{}},
		{"cluster 非整数", "produceRate", map[string]string{"cluster": "abc"}},
		{"cluster 小数", "produceRate", map[string]string{"cluster": "1.5"}},
		{"cluster 负数", "produceRate", map[string]string{"cluster": "-3"}},
		{"broker 非整数", "pro", map[string]string{"cluster": eqCluster, "broker": "x"}},
		{"broker 空串", "pro", map[string]string{"cluster": eqCluster, "broker": ""}},
		{"topic 非法字符", "produce_rate", map[string]string{"cluster": eqCluster, "topic": "bad topic"}},
		{"topic 注入引号", "produce_rate", map[string]string{"cluster": eqCluster, "topic": `a"b`}},
		{"topic 注入 $", "produce_rate", map[string]string{"cluster": eqCluster, "topic": "a$b"}},
		{"topic 超长", "produce_rate", map[string]string{"cluster": eqCluster, "topic": strings.Repeat("t", 250)}},
		{"缺少 topic", "produce_rate", map[string]string{"cluster": eqCluster}},
		{"group 非法字符", "consume_rate", map[string]string{"cluster": eqCluster, "topic": eqTopic, "group": "g/1"}},
		{"group 超长", "consume_rate", map[string]string{"cluster": eqCluster, "topic": eqTopic, "group": strings.Repeat("g", 201)}},
		{"缺少 group", "consume_rate", map[string]string{"cluster": eqCluster, "topic": eqTopic}},
	}
	for _, c := range cases {
		if _, err := BuildQuery(c.key, c.args); err == nil {
			t.Errorf("%s: BuildQuery(%q, %v) 应返回 error", c.name, c.key, c.args)
		}
	}
	// 正例：BM 'all' 模式 broker 省略可渲染，且不含 broker_id
	got, err := BuildQuery("pro", map[string]string{"cluster": eqCluster})
	if err != nil {
		t.Fatalf("all 模式渲染失败: %v", err)
	}
	if strings.Contains(got, "broker_id") {
		t.Errorf("all 模式不应含 broker_id: %s", got)
	}
	// 正例：未声明参数被忽略——渲染结果与仅传已声明参数完全一致
	base, err := BuildQuery("produceRate", map[string]string{"cluster": eqCluster})
	if err != nil {
		t.Fatalf("基线渲染失败: %v", err)
	}
	extra, err := BuildQuery("produceRate", map[string]string{"cluster": eqCluster, "topic": eqTopic, "quantile": "0.9"})
	if err != nil {
		t.Fatalf("含未声明参数渲染失败: %v", err)
	}
	if base != extra {
		t.Errorf("未声明参数应被忽略:\n base  = %s\n extra = %s", base, extra)
	}
}

// TestPromQLBrokerMonitorMultiArgTemplates BrokerMonitor 的 request/error 标签分组模板
// 与 broker 过滤的多参数组合渲染。
// 说明：前端实际模板中不存在 quantile 参数（ArgQuantile 为设计文档预留类型；
// request="Produce"/error!~"NONE" 均为模板内固定值），故按模板实际出现断言。
func TestPromQLBrokerMonitorMultiArgTemplates(t *testing.T) {
	withBroker := map[string]string{"cluster": eqCluster, "broker": eqBroker}
	allMode := map[string]string{"cluster": eqCluster}

	cases := []struct {
		key  string
		args map[string]string
		want string
	}{
		{"errors", withBroker,
			`sum by (request, error) (rate(kafka_network_requestmetrics_errors_total{app="kmanager",cluster_id="3",error!~"NONE",broker_id="2"}[30s]))`},
		{"errors", allMode,
			`sum by (request, error) (rate(kafka_network_requestmetrics_errors_total{app="kmanager",cluster_id="3",error!~"NONE"}[30s]))`},
		{"pro", withBroker,
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="Produce",broker_id="2"}`},
		{"pro", allMode,
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="Produce"}`},
		{"fetch", withBroker,
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="FetchConsumer",broker_id="2"}`},
		{"follower", withBroker,
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="FetchFollower",broker_id="2"}`},
		{"remoteTime", withBroker,
			`kafka_network_requestmetrics_remotetimems{app="kmanager",cluster_id="3",request="FetchConsumer",broker_id="2"}`},
		{"brokerMonitor.lag", withBroker,
			`kafka_server_replicafetchermanager_maxlag{app="kmanager",cluster_id="3",broker_id="2"}`},
		{"brokerMonitor.lag", allMode,
			`kafka_server_replicafetchermanager_maxlag{app="kmanager",cluster_id="3"}`},
	}
	for _, c := range cases {
		got, err := BuildQuery(c.key, c.args)
		if err != nil {
			t.Errorf("key %q 渲染失败: %v", c.key, err)
			continue
		}
		if got != c.want {
			t.Errorf("key %q(%v) 渲染不一致:\n got  = %s\n want = %s", c.key, c.args, got, c.want)
		}
	}
}

// TestPromQLEquivalenceWithFrontend Task 1.5 等价性自检：
// 每页抽样 ≥5 条 + 全部复杂表达式（nonPreferred / errors / max by (partition) / sum by (consumergroup)），
// 相同 cluster/broker/topic 参数下注册表渲染结果与前端模板串逐字一致（强于仅空白差异的验收线）。
// want 串为 frontend 三个 TSX 原文的逐字誊写（${clusterId}→"3"、${brokerFilter}→两态、
// ${selectedTopic}→"test.topic-1"、${selectedConsumerGroup}→"group-1"）。
func TestPromQLEquivalenceWithFrontend(t *testing.T) {
	cases := []struct {
		page string // ClusterOverview | BrokerMonitor | TopicMonitor
		src  string // 前端来源行号
		key  string
		args map[string]string
		want string
	}{
		// ── ClusterOverview.tsx:148-183 抽样 11 条（含复杂表达式 nonPreferred）──
		{"CO", "ClusterOverview.tsx:150", "topicPartitions", coArgs(),
			`sum(kafka_topic_partitions{app="kmanager",cluster_id="3",topic!~"__.*"})`},
		{"CO", "ClusterOverview.tsx:151", "cgMemberCount", coArgs(),
			`count(kafka_consumergroup_members{app="kmanager",cluster_id="3",consumergroup!~"__.*"})`},
		{"CO", "ClusterOverview.tsx:153", "isrTotal", coArgs(),
			`sum(kafka_topic_partition_in_sync_replica{app="kmanager",cluster_id="3"})`},
		{"CO", "ClusterOverview.tsx:154", "nonPreferred", coArgs(),
			`(count(kafka_topic_partition_leader_is_preferred{app="kmanager",cluster_id="3"}<1)or vector(0))and(count(kafka_topic_partition_leader_is_preferred{app="kmanager",cluster_id="3"})>0)or(absent(kafka_topic_partition_leader_is_preferred{app="kmanager",cluster_id="3"})and vector(-1))`},
		{"CO", "ClusterOverview.tsx:166", "invalidMagic", coArgs(),
			`sum(kafka_server_brokertopicmetrics_invalidmagicnumberrecords_total{app="kmanager",cluster_id="3"})`},
		{"CO", "ClusterOverview.tsx:171", "produceRate", coArgs(),
			`sum(rate(kafka_topic_partition_current_offset{app="kmanager",cluster_id="3",topic!~"__.*"}[30s]))`},
		{"CO", "ClusterOverview.tsx:172", "consumeRate", coArgs(),
			`sum(rate(kafka_consumergroup_current_offset{app="kmanager",cluster_id="3"}[30s]))`},
		{"CO", "ClusterOverview.tsx:173", "lagTrend", coArgs(),
			`sum(kafka_consumergroup_lag_sum{app="kmanager",cluster_id="3"})`},
		{"CO", "ClusterOverview.tsx:176", "clusterOverview.bytesIn", coArgs(),
			`sum(rate(kafka_server_brokertopicmetrics_bytesin_total{app="kmanager",cluster_id="3"}[30s]))`},
		{"CO", "ClusterOverview.tsx:178", "bytesRejected", coArgs(),
			`sum(rate(kafka_server_brokertopicmetrics_bytesrejected_total{app="kmanager",cluster_id="3"}[30s]))`},
		{"CO", "ClusterOverview.tsx:181", "messagesIn", coArgs(),
			`sum(rate(kafka_server_brokertopicmetrics_messagesin_total{app="kmanager",cluster_id="3"}[30s]))`},

		// ── BrokerMonitor.tsx:257-311 抽样 15 条（request 三种取值 + error 分组 + broker 两态）──
		{"BM", "BrokerMonitor.tsx:258", "pro", bmWithBroker(),
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="Produce",broker_id="2"}`},
		{"BM", "BrokerMonitor.tsx:258", "pro", bmAll(),
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="Produce"}`},
		{"BM", "BrokerMonitor.tsx:259", "fetch", bmAll(),
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="FetchConsumer"}`},
		{"BM", "BrokerMonitor.tsx:260", "follower", bmWithBroker(),
			`kafka_network_requestmetrics_totaltimems{app="kmanager",cluster_id="3",request="FetchFollower",broker_id="2"}`},
		{"BM", "BrokerMonitor.tsx:261", "brokerMonitor.lag", bmWithBroker(),
			`kafka_server_replicafetchermanager_maxlag{app="kmanager",cluster_id="3",broker_id="2"}`},
		{"BM", "BrokerMonitor.tsx:261", "brokerMonitor.lag", bmAll(),
			`kafka_server_replicafetchermanager_maxlag{app="kmanager",cluster_id="3"}`},
		{"BM", "BrokerMonitor.tsx:262", "brokerMonitor.bytesIn", bmAll(),
			`rate(kafka_server_brokertopicmetrics_bytesin_total{app="kmanager",cluster_id="3"}[30s])`},
		{"BM", "BrokerMonitor.tsx:268", "errors", bmWithBroker(),
			`sum by (request, error) (rate(kafka_network_requestmetrics_errors_total{app="kmanager",cluster_id="3",error!~"NONE",broker_id="2"}[30s]))`},
		{"BM", "BrokerMonitor.tsx:268", "errors", bmAll(),
			`sum by (request, error) (rate(kafka_network_requestmetrics_errors_total{app="kmanager",cluster_id="3",error!~"NONE"}[30s]))`},
		{"BM", "BrokerMonitor.tsx:273", "isrShrinks", bmWithBroker(),
			`rate(kafka_server_replicamanager_isrshrinks_total{app="kmanager",cluster_id="3",broker_id="2"}[30s])`},
		{"BM", "BrokerMonitor.tsx:280", "isrFailed", bmWithBroker(),
			`sum(kafka_server_replicamanager_failedisrupdates_total{app="kmanager",cluster_id="3",broker_id="2"})`},
		{"BM", "BrokerMonitor.tsx:282", "uncleanLeader", bmAll(),
			`sum(kafka_controller_controllerstats_uncleanleaderelections_total{app="kmanager",cluster_id="3"})`},
		{"BM", "BrokerMonitor.tsx:290", "cpu", bmAll(),
			`rate(process_cpu_seconds_total{app="kmanager",cluster_id="3"}[30s])`},
		{"BM", "BrokerMonitor.tsx:309", "jvmDead", bmAll(),
			`max(jvm_threads_deadlocked{app="kmanager",cluster_id="3"})`},
		{"BM", "BrokerMonitor.tsx:310", "jvmBuf", bmWithBroker(),
			`jvm_buffer_pool_used_bytes{app="kmanager",cluster_id="3",broker_id="2"}`},

		// ── TopicMonitor.tsx 全量 10 条（topic/group/partition 参数 + instant 用法）──
		{"TM", "TopicMonitor.tsx:126", "topic_list", tmArgs(),
			`kafka_topic_partitions{app="kmanager",cluster_id="3"}`},
		{"TM", "TopicMonitor.tsx:168", "produce_rate", tmArgs(),
			`rate(kafka_topic_partition_current_offset{app="kmanager",cluster_id="3",topic="test.topic-1"}[30s])`},
		{"TM", "TopicMonitor.tsx:175", "log_size", tmArgs(),
			`max by (partition) (kafka_log_log_size{app="kmanager",cluster_id="3",topic="test.topic-1"})`},
		{"TM", "TopicMonitor.tsx:176", "log_end_offset", tmArgs(),
			`max by (partition) (kafka_log_log_logendoffset{app="kmanager",cluster_id="3",topic="test.topic-1"})`},
		{"TM", "TopicMonitor.tsx:177", "isr_count", tmArgs(),
			`max by (partition) (kafka_cluster_partition_insyncreplicascount{app="kmanager",cluster_id="3",topic="test.topic-1"})`},
		{"TM", "TopicMonitor.tsx:178", "replica_count", tmArgs(),
			`max by (partition) (kafka_cluster_partition_replicascount{app="kmanager",cluster_id="3",topic="test.topic-1"})`},
		{"TM", "TopicMonitor.tsx:179", "under_replicated", tmArgs(),
			`sum(kafka_cluster_partition_underreplicated{app="kmanager",cluster_id="3",topic="test.topic-1"})`},
		{"TM", "TopicMonitor.tsx:187", "consume_rate", tmArgs(),
			`rate(kafka_consumergroup_current_offset{app="kmanager",cluster_id="3",topic="test.topic-1",consumergroup="group-1"}[30s])`},
		{"TM", "TopicMonitor.tsx:192", "topicMonitor.lag", tmArgs(),
			`kafka_consumergroup_lag{app="kmanager",cluster_id="3",topic="test.topic-1",consumergroup="group-1"}`},
		{"TM", "TopicMonitor.tsx:262", "cg_lags", tmArgs(),
			`sum(kafka_consumergroup_lag_sum{app="kmanager",cluster_id="3",topic="test.topic-1"}) by (consumergroup)`},
	}
	counts := map[string]int{}
	for _, c := range cases {
		counts[c.page]++
		got, err := BuildQuery(c.key, c.args)
		if err != nil {
			t.Errorf("[%s %s] key %q 渲染失败: %v", c.page, c.src, c.key, err)
			continue
		}
		if got != c.want {
			t.Errorf("[%s %s] key %q 与前端模板串不一致:\n got  = %s\n want = %s", c.page, c.src, c.key, got, c.want)
		}
	}
	// 每页抽样数满足 Task 1.5 要求（≥5）
	for page, want := range map[string]int{"CO": 5, "BM": 5, "TM": 5} {
		if counts[page] < want {
			t.Errorf("页面 %s 等价性抽样仅 %d 条 (<%d)", page, counts[page], want)
		}
	}
}

func coArgs() map[string]string { return map[string]string{"cluster": eqCluster} }
func bmWithBroker() map[string]string {
	return map[string]string{"cluster": eqCluster, "broker": eqBroker}
}
func bmAll() map[string]string { return map[string]string{"cluster": eqCluster} }
func tmArgs() map[string]string {
	return map[string]string{"cluster": eqCluster, "topic": eqTopic, "group": eqGroup}
}
