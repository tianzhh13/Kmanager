package monitor

// jmx_diag.go —— JMX 名字覆盖诊断（2026-12-11 hotfix）
//
// 背景：JMX 采集写入路径与批量查询注册表是两个独立维护的名字集合（映射表 vs
// 注册表模板）。Exporter 实际输出名（JMX 原始名或 CamelCase 旧名经 dualNameMappings
// 归一后的名字）一旦与注册表查询名字不一致，现象是「采集日志照常成功、VM 写入成功、
// 图表持续为空」——现有日志与冒烟都无法暴露该不一致，只能靠 VM 直查。
//
// LogJMXNameCoverageGaps 每轮采集结束时核对 JMX 家族注册表名字是否出现在本轮实际
// 写入的名字集合中，缺失即 WARN 点名 key→名字，部署侧贴日志即可定位。
// RegistryJMXMetricKeys 只含 JMX 家族 key——AdminClient/TopicMonitor 查询名字由
// 采集端按固定名写入，与 JMX 名字匹配问题无关。

import (
	"fmt"
	"strings"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/pkg/victoriametrics"
)

// RegistryJMXMetricKeys 注册表中由 JMX Exporter 产出的查询 key 集合（JMX 家族）：
// ClusterOverview JMX 组（18）+ BrokerMonitor 全部（53）+ TopicMonitor JMX 组（5）。
var RegistryJMXMetricKeys = []string{
	// ClusterOverview JMX 即时组
	"activeBroker", "fencedBroker", "globalPartition", "globalTopic",
	"replicaImbalance", "offlinePartitions", "activeController",
	"offlineLogDirCount", "logDirOffline", "invalidMagic", "invalidCrc", "invalidOffset",
	// ClusterOverview JMX 范围组
	"clusterOverview.bytesIn", "clusterOverview.bytesOut", "bytesRejected",
	"failedProduce", "failedFetch", "messagesIn",
	// BrokerMonitor 全部（顺序与前端查询表一致）
	"pro", "fetch", "follower", "brokerMonitor.lag", "brokerMonitor.bytesIn", "brokerMonitor.bytesOut",
	"queueTime", "localTime", "remoteTime", "throttleTime", "errors",
	"replIn", "replOut", "reassignIn", "reassignOut", "isrShrinks", "isrExpands",
	"responseQueue", "handlerIdle", "networkIdle", "diskRead", "diskWrite",
	"isrFailed", "ctrlEventQueue", "uncleanLeader", "delayedOps", "purgatory",
	"fetchExpires", "minFetch", "failedParts", "deadThreads",
	"logFlush", "cpu", "resMem", "virtMem", "procStart", "maxFds", "openFds",
	"cleanerDirty", "cleanerSince", "cleanerBytes", "cleanerParts", "cleanerRecopy",
	"cleanerDead", "cleanerBuf", "cleanerClean", "cleanerCompact",
	"jvmGc", "jvmGcCount", "jvmMem", "jvmThreads", "jvmDead", "jvmBuf",
	// TopicMonitor JMX 组
	"log_size", "log_end_offset", "isr_count", "replica_count", "under_replicated",
}

// LogJMXNameCoverageGaps 名字覆盖诊断：核对 JMX 家族注册表查询的指标名是否出现在
// 本轮实际写入 VM 的名字集合中。缺失 = JMX Exporter 输出名与注册表/映射不一致——
// 采集照常成功、图表却持续为空的典型根因；WARN 直接点名缺失的 key→名字。
func LogJMXNameCoverageGaps(clusterID int64, written []victoriametrics.Metric) {
	nameSet := make(map[string]struct{}, len(written))
	for _, m := range written {
		nameSet[m.Name] = struct{}{}
	}
	all := ExtractMetricNames()
	var missing []string
	for _, key := range RegistryJMXMetricKeys {
		name, ok := all[key]
		if !ok {
			continue // 模板解析失败不参与诊断
		}
		if _, found := nameSet[name]; !found {
			missing = append(missing, fmt.Sprintf("%s→%s", key, name))
		}
	}
	if len(missing) == 0 {
		return
	}
	logger.Warn("Registry JMX metric names missing from written series this round",
		"component", "collector",
		"cluster_id", clusterID,
		"count", len(missing),
		"missing", strings.Join(missing, ","))
}
