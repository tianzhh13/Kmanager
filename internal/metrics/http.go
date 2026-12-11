package metrics

import (
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"kafka-management-platform/pkg/victoriametrics"
)

// 平台自指标集（design §6 D6 / REQ-E1）。全局注册到 Default()，由 router 的 GET /metrics 渲染。
var (
	// HTTP 请求计数与耗时分布。route 取 gin 的全路由模板（FullPath），
	// 避免把任意路径值打进标签造成基数爆炸。
	HTTPRequestsTotal = NewCounter("kmanager_http_requests_total", "HTTP requests by route/method/code", nil)
	HTTPRequestDuration = NewHistogram("kmanager_http_request_duration_seconds", "HTTP request duration by route",
		[]float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}, nil)

	// Collector 自观测（Task 12.3 每轮更新/写入）
	CollectorRoundDuration = NewGauge("kmanager_collector_round_duration_seconds", "last collector round duration", nil)
	CollectorSeriesWritten = NewCounter("kmanager_collector_series_written_total", "series written to VM in total", nil)
	CollectorVMWriteFailed = NewCounter("kmanager_collector_vm_write_failed_total", "VM write failures in total", nil)
	CollectorLagFetchFailed = NewCounter("kmanager_collector_lag_fetch_failed_total", "lag/end-offset fetch failures in total", nil)

	// VM 查询失败计数（batch-query handler 记录）
	VMQueryFailed = NewCounter("kmanager_vm_query_failed_total", "VictoriaMetrics query failures", nil)
)

// GinMetricsMiddleware HTTP 指标埋点（Task 12.2）：route 用 FullPath（未匹配路由归为 "<unmatched>"）。
func GinMetricsMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		route := c.FullPath()
		if route == "" {
			route = "<unmatched>"
		}
		code := strconv.Itoa(c.Writer.Status())
		elapsed := time.Since(start).Seconds()

		defaultRegistry.ensureRegistered(HTTPRequestsTotal, HTTPRequestDuration)
		HTTPRequestsTotal.With(map[string]string{"route": route, "method": c.Request.Method, "code": code}).Add(1)
		HTTPRequestDuration.With(map[string]string{"route": route}).Observe(elapsed)
	}
}

// RenderHandlerFunc 返回渲染 Prometheus 文本的 gin.HandlerFunc（GET /metrics）。
func RenderHandlerFunc() gin.HandlerFunc {
	return func(c *gin.Context) {
		defaultRegistry.ensureRegistered(
			HTTPRequestsTotal, HTTPRequestDuration,
			CollectorRoundDuration, CollectorSeriesWritten, CollectorVMWriteFailed, CollectorLagFetchFailed,
			VMQueryFailed,
		)
		c.Header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		c.String(200, RenderPrometheus())
	}
}

// ── Collector 自指标快照桥接 ────────────────────────────────────────────────

// CollectorSnapshot 采集器一轮的自观测汇总（Task 12.3）。
type CollectorSnapshot struct {
	RoundDurationSeconds float64 // 本轮总耗时
	SeriesWritten        int64   // 本轮写入序列数
	VMWriteFailed        bool    // 本轮是否发生写失败
	LagFetchFailures     int64   // 本轮 end-offset/lag 拉取失败增量
}

// RecordCollectorRound 更新 gauge 并累加计数器（collector 每轮结束调用）。
func RecordCollectorRound(s CollectorSnapshot) {
	CollectorRoundDuration.Set(s.RoundDurationSeconds)
	if s.SeriesWritten > 0 {
		CollectorSeriesWritten.Add(float64(s.SeriesWritten))
	}
	if s.VMWriteFailed {
		CollectorVMWriteFailed.Add(1)
	}
	if s.LagFetchFailures > 0 {
		CollectorLagFetchFailed.Add(float64(s.LagFetchFailures))
	}
}

// BuildSelfMetrics 把当前注册表内容转换为可写入 VictoriaMetrics 的样本序列
// （复用 pkg/victoriametrics.Metric 结构；histogram 已按 _bucket/_sum/_count 展开）。
// collector 每轮将自指标随业务序列同批写入 VM，使平台自身可被 VM 监控（Task 12.3）。
func BuildSelfMetrics(extraLabels map[string]string) []victoriametrics.Metric {
	defaultRegistry.ensureRegistered(
		HTTPRequestsTotal, HTTPRequestDuration,
		CollectorRoundDuration, CollectorSeriesWritten, CollectorVMWriteFailed, CollectorLagFetchFailed,
		VMQueryFailed,
	)
	return parseExposition(RenderPrometheus(), extraLabels)
}

// parseExposition 解析本包生成的 Prometheus 文本（行格式受控：# HELP/# TYPE/name{labels} value）。
// 仅解析本包可生成的子集；extraLabels 合并进每条样本（如 app="kmanager"）。
func parseExposition(text string, extraLabels map[string]string) []victoriametrics.Metric {
	var samples []victoriametrics.Metric
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, labelsStr, value, ok := splitSampleLine(line)
		if !ok {
			continue
		}
		labels := make(map[string]string, len(labelsStr)+len(extraLabels))
		for k, v := range labelsStr {
			labels[k] = v
		}
		for k, v := range extraLabels {
			labels[k] = v
		}
		samples = append(samples, victoriametrics.Metric{Name: name, Value: value, Labels: labels})
	}
	return samples
}

// splitSampleLine 解析一行样本："name{k=\"v\",...} 1.5" → name、labels、value。
func splitSampleLine(line string) (string, map[string]string, float64, bool) {
	sp := strings.LastIndexByte(line, ' ')
	if sp <= 0 {
		return "", nil, 0, false
	}
	valuePart := line[sp+1:]
	head := line[:sp]
	v, err := strconv.ParseFloat(valuePart, 64)
	if err != nil {
		return "", nil, 0, false
	}

	name := head
	labels := make(map[string]string)
	if i := strings.IndexByte(head, '{'); i >= 0 && strings.HasSuffix(head, "}") {
		name = head[:i]
		body := head[i+1 : len(head)-1]
		for _, pair := range splitLabelPairs(body) {
			eq := strings.IndexByte(pair, '=')
			if eq <= 0 {
				continue
			}
			key := pair[:eq]
			val := strings.Trim(pair[eq+1:], `"`)
			val = strings.ReplaceAll(val, `\"`, `"`)
			val = strings.ReplaceAll(val, `\\`, `\`)
			labels[key] = val
		}
	}
	return name, labels, v, true
}

// splitLabelPairs 按逗号切分标签对，跳过引号内的逗号。
func splitLabelPairs(body string) []string {
	var pairs []string
	inQuote := false
	escaped := false
	start := 0
	for i := 0; i < len(body); i++ {
		ch := body[i]
		switch {
		case escaped:
			escaped = false
		case ch == '\\':
			escaped = true
		case ch == '"':
			inQuote = !inQuote
		case ch == ',' && !inQuote:
			pairs = append(pairs, body[start:i])
			start = i + 1
		}
	}
	if start < len(body) {
		pairs = append(pairs, body[start:])
	}
	return pairs
}

// ResetForTest 重置全局注册表（仅测试使用）。
func ResetForTest() { Default().Reset() }
