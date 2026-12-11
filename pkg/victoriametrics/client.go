package victoriametrics

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"kafka-management-platform/internal/logger"
)

// Client VictoriaMetrics 客户端
type Client struct {
	writeURL   string
	queryURL   string
	httpClient *http.Client
	enabled    bool
	writeRetry int // 写失败最大重试次数
}

const (
	writeBatchSize = 5000 // 每批最大写入指标数
	appLabel       = "app"
	appName        = "kmanager"

	// defaultQueryTimeout 查询/写入默认 HTTP 超时（可由 config 注入覆盖）
	defaultQueryTimeout = 30 * time.Second
	// maxWriteRetry 写失败最大重试次数（封顶 2 次，退避 100ms/500ms）
	maxWriteRetry = 2
)

// writeRetryBackoffs 第 n 次重试前的退避间隔（下标 n-1）
var writeRetryBackoffs = [...]time.Duration{100 * time.Millisecond, 500 * time.Millisecond}

// ClientOptions 可选配置（超时/重试由 config 注入）
type ClientOptions struct {
	// QueryTimeout 查询/写入 HTTP 请求超时；<=0 使用默认 30s
	QueryTimeout time.Duration
	// WriteRetry 写失败最大重试次数；<=0 或超过 2 时按默认/封顶 2 处理
	WriteRetry int
}

// NewClient 创建 VictoriaMetrics 客户端（向后兼容签名：默认 30s 超时、写失败重试 2 次）
func NewClient(writeURL, queryURL string, enabled bool) *Client {
	return NewClientWithOptions(writeURL, queryURL, enabled, ClientOptions{
		QueryTimeout: defaultQueryTimeout,
		WriteRetry:   maxWriteRetry,
	})
}

// NewClientWithOptions 创建 VictoriaMetrics 客户端（超时/重试可从 config 注入）
func NewClientWithOptions(writeURL, queryURL string, enabled bool, opts ClientOptions) *Client {
	timeout := opts.QueryTimeout
	if timeout <= 0 {
		timeout = defaultQueryTimeout
	}
	retry := opts.WriteRetry
	if retry <= 0 || retry > maxWriteRetry {
		retry = maxWriteRetry
	}
	return &Client{
		writeURL:   writeURL,
		queryURL:   queryURL,
		enabled:    enabled,
		writeRetry: retry,
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

// QueryTimeout 返回当前 HTTP 请求超时配置
func (c *Client) QueryTimeout() time.Duration {
	return c.httpClient.Timeout
}

// WriteRetry 返回当前写失败最大重试次数
func (c *Client) WriteRetry() int {
	return c.writeRetry
}

// Metric 指标
type Metric struct {
	Name   string
	Value  float64
	Labels map[string]string
}

// Write 写入指标（Prometheus 文本导入格式，自动分片）
func (c *Client) Write(ctx context.Context, metrics []Metric) error {
	if !c.enabled {
		return nil
	}

	// 分片写入，每批最多 writeBatchSize 条
	for i := 0; i < len(metrics); i += writeBatchSize {
		end := i + writeBatchSize
		if end > len(metrics) {
			end = len(metrics)
		}
		batch := metrics[i:end]
		if err := c.writeBatch(ctx, batch); err != nil {
			return fmt.Errorf("write metrics batch [%d:%d] failed: %w", i, end, err)
		}
	}

	return nil
}

// writeBatch 写入单批指标（失败自动重试 ≤writeRetry 次，退避 100ms/500ms，重试期间遵守 context 取消）
func (c *Client) writeBatch(ctx context.Context, metrics []Metric) error {
	payload := buildPrometheusPayload(metrics)

	var lastErr error
	for attempt := 0; attempt <= c.writeRetry; attempt++ {
		if attempt > 0 {
			backoff := writeRetryBackoffs[attempt-1]
			if attempt-1 >= len(writeRetryBackoffs) {
				backoff = writeRetryBackoffs[len(writeRetryBackoffs)-1]
			}
			logger.Warn("VictoriaMetrics write failed, retrying",
				"component", "victoriametrics",
				"attempt", attempt,
				"max_retry", c.writeRetry,
				"backoff", backoff.String(),
				"error", lastErr)
			// 退避等待期间遵守 context 取消
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("write metrics canceled during retry backoff: %w", ctx.Err())
			case <-timer.C:
			}
		}

		retryable, err := c.doWrite(ctx, payload)
		if err == nil {
			return nil
		}
		lastErr = err
		// 仅网络错误与 5xx 可重试；4xx 属于请求本身的问题，立即失败
		if !retryable {
			return lastErr
		}
	}
	return lastErr
}

// doWrite 执行一次写入请求；retryable 表示该错误是否值得重试（网络错误/5xx）
func (c *Client) doWrite(ctx context.Context, payload []byte) (retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.writeURL, bytes.NewReader(payload))
	if err != nil {
		return false, fmt.Errorf("create request failed: %w", err)
	}
	req.Header.Set("Content-Type", "text/plain")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return true, fmt.Errorf("write metrics failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode >= http.StatusInternalServerError,
			fmt.Errorf("write metrics failed: status=%d, body=%s", resp.StatusCode, string(body))
	}

	return false, nil
}

// buildPrometheusPayload 构建单批指标的 Prometheus 文本格式 payload
func buildPrometheusPayload(metrics []Metric) []byte {
	var buf bytes.Buffer
	for _, m := range metrics {
		buf.WriteString(m.Name)
		// 始终注入 app="kmanager" 标签
		buf.WriteString("{")
		buf.WriteString(appLabel)
		buf.WriteString("=\"")
		buf.WriteString(appName)
		buf.WriteString("\"")
		for k, v := range m.Labels {
			buf.WriteString(",")
			buf.WriteString(k)
			buf.WriteString("=\"")
			buf.WriteString(escapeLabelValue(v))
			buf.WriteString("\"")
		}
		buf.WriteString("}")
		buf.WriteString(" ")
		buf.WriteString(strconv.FormatFloat(m.Value, 'f', -1, 64))
		buf.WriteString("\n")
	}
	return buf.Bytes()
}

// WriteBatch 批量写入指标
func (c *Client) WriteBatch(ctx context.Context, metrics []Metric) error {
	return c.Write(ctx, metrics)
}

// queryRequest 执行查询 GET 请求（全参数经 url.Values.Encode() 转义，防止参数注入）
func (c *Client) queryRequest(ctx context.Context, op, path string, params url.Values) ([]byte, error) {
	reqURL := c.queryURL + path
	if encoded := params.Encode(); encoded != "" {
		reqURL += "?" + encoded
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("create request failed: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s failed: %w", op, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("%s failed: status=%d, body=%s", op, resp.StatusCode, string(body))
	}

	return io.ReadAll(io.LimitReader(resp.Body, 50*1024*1024)) // 限制 50MB
}

// Query 查询指标（PromQL/MetricsQL）
func (c *Client) Query(ctx context.Context, query string) ([]byte, error) {
	if !c.enabled {
		return nil, fmt.Errorf("victoriametrics is not enabled")
	}

	params := url.Values{}
	params.Set("query", query)
	return c.queryRequest(ctx, "query metrics", "/api/v1/query", params)
}

// QueryRange 范围查询
func (c *Client) QueryRange(ctx context.Context, query string, start, end time.Time, step string) ([]byte, error) {
	if !c.enabled {
		return nil, fmt.Errorf("victoriametrics is not enabled")
	}

	// 全参数统一经 url.Values.Encode() 转义（step 等特殊字符不会注入额外 URL 参数）
	params := url.Values{}
	params.Set("query", query)
	params.Set("start", strconv.FormatInt(start.Unix(), 10))
	params.Set("end", strconv.FormatInt(end.Unix(), 10))
	params.Set("step", step)
	return c.queryRequest(ctx, "query range", "/api/v1/query_range", params)
}

// QueryInstant 即时查询
func (c *Client) QueryInstant(ctx context.Context, query string) ([]byte, error) {
	if !c.enabled {
		return nil, fmt.Errorf("victoriametrics is not enabled")
	}

	params := url.Values{}
	params.Set("query", query)
	return c.queryRequest(ctx, "query instant", "/api/v1/query", params)
}

// HealthCheck 检查连接
func (c *Client) HealthCheck(ctx context.Context) error {
	if !c.enabled {
		return nil
	}

	// 尝试查询一个简单的指标（参数同样经 url.Values 转义）
	params := url.Values{}
	params.Set("query", "up")

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		c.queryURL+"/api/v1/query?"+params.Encode(), nil)
	if err != nil {
		return err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check failed: status=%d", resp.StatusCode)
	}

	return nil
}

// IsEnabled 是否启用
func (c *Client) IsEnabled() bool {
	return c.enabled
}

// escapeLabelValue 转义标签值
func escapeLabelValue(v string) string {
	v = strings.ReplaceAll(v, "\\", "\\\\")
	v = strings.ReplaceAll(v, "\"", "\\\"")
	v = strings.ReplaceAll(v, "\n", "\\n")
	return v
}
