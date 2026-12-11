package victoriametrics

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestQueryRangeEscapesStep 特殊字符 step 不得注入额外 URL 参数（REQ-B6）
func TestQueryRangeEscapesStep(t *testing.T) {
	var gotRawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRawQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.URL, true)
	start := time.Unix(1700000000, 0)
	end := time.Unix(1700000600, 0)

	_, err := c.QueryRange(context.Background(), `up{job="a&b"}`, start, end, "1m&extra=1")
	if err != nil {
		t.Fatalf("QueryRange returned error: %v", err)
	}

	// 原始 query 串中不得出现独立的 extra 参数
	if strings.Contains(gotRawQuery, "&extra=") || strings.Contains(gotRawQuery, "extra=1&") {
		t.Fatalf("step injection leaked into raw query: %s", gotRawQuery)
	}

	q, err := url.ParseQuery(gotRawQuery)
	if err != nil {
		t.Fatalf("failed to parse raw query %q: %v", gotRawQuery, err)
	}
	if len(q) != 4 {
		t.Fatalf("expected exactly 4 params (query/start/end/step), got %d: %v", len(q), q)
	}
	if _, ok := q["extra"]; ok {
		t.Fatalf("unexpected 'extra' param in: %v", q)
	}
	if got := q.Get("step"); got != "1m&extra=1" {
		t.Fatalf("step value not round-tripped: got %q", got)
	}
	if got := q.Get("query"); got != `up{job="a&b"}` {
		t.Fatalf("query value not round-tripped: got %q", got)
	}
	if got := q.Get("start"); got != "1700000000" {
		t.Fatalf("start value mismatch: got %q", got)
	}
	if got := q.Get("end"); got != "1700000600" {
		t.Fatalf("end value mismatch: got %q", got)
	}
}

// TestQueryEscapesParams Query/QueryInstant 参数同样必须经 url.Values 转义
func TestQueryEscapesParams(t *testing.T) {
	var gotRawQuery string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRawQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"success"}`))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.URL, true)
	query := `rate(kafka_messages_in_total[5m]) > 1 & extra=1`
	if _, err := c.Query(context.Background(), query); err != nil {
		t.Fatalf("Query returned error: %v", err)
	}
	if strings.Contains(gotRawQuery, "&extra=1") {
		t.Fatalf("query injection leaked into raw query: %s", gotRawQuery)
	}
	q, err := url.ParseQuery(gotRawQuery)
	if err != nil {
		t.Fatalf("failed to parse raw query %q: %v", gotRawQuery, err)
	}
	if len(q) != 1 || q.Get("query") != query {
		t.Fatalf("query params not exactly [query]=%q: %v", query, q)
	}

	// QueryInstant 与 Query 同路径，顺带验证
	gotRawQuery = ""
	if _, err := c.QueryInstant(context.Background(), query); err != nil {
		t.Fatalf("QueryInstant returned error: %v", err)
	}
	q2, err := url.ParseQuery(gotRawQuery)
	if err != nil || len(q2) != 1 || q2.Get("query") != query {
		t.Fatalf("QueryInstant params not escaped: %q %v %v", gotRawQuery, q2, err)
	}
}

// TestWriteRetriesOnServerError 前两次 500 第三次 200：必须重试至成功（REQ-F3）
func TestWriteRetriesOnServerError(t *testing.T) {
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) <= 2 {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("boom"))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.URL, true) // 默认 WriteRetry=2
	err := c.Write(context.Background(), []Metric{{Name: "test_metric", Value: 1}})
	if err != nil {
		t.Fatalf("Write should succeed on 3rd attempt, got error: %v", err)
	}
	if got := atomic.LoadInt32(&attempts); got != 3 {
		t.Fatalf("expected 3 attempts (2 retries), got %d", got)
	}
}

// TestWriteRetryExhausted 持续 500：重试次数封顶 2 次（共 3 次尝试），退避 100ms/500ms 生效
func TestWriteRetryExhausted(t *testing.T) {
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("boom"))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.URL, true)
	start := time.Now()
	err := c.Write(context.Background(), []Metric{{Name: "test_metric", Value: 1}})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Write should fail after retries exhausted")
	}
	if !strings.Contains(err.Error(), "status=500") {
		t.Fatalf("error should carry upstream status, got: %v", err)
	}
	if got := atomic.LoadInt32(&attempts); got != 3 {
		t.Fatalf("expected exactly 3 attempts (1+2 retries), got %d", got)
	}
	// 两次退避 100ms+500ms 必须被遵守
	if elapsed < 550*time.Millisecond {
		t.Fatalf("retry backoffs (100ms+500ms) not observed, elapsed=%v", elapsed)
	}
}

// TestWriteRetryRespectsContextCancel 重试退避期间 context 取消必须立即返回
func TestWriteRetryRespectsContextCancel(t *testing.T) {
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.URL, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// 第一次失败后的 100ms 退避窗口内触发取消
	time.AfterFunc(50*time.Millisecond, cancel)

	err := c.Write(ctx, []Metric{{Name: "test_metric", Value: 1}})
	if err == nil {
		t.Fatal("Write should fail when context canceled")
	}
	if !strings.Contains(err.Error(), "canceled during retry backoff") {
		t.Fatalf("error should mention cancel during backoff, got: %v", err)
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Fatalf("no further attempt should happen after cancel, got %d attempts", got)
	}
}

// TestWriteRetrySkips4xx 4xx 属于请求自身问题，不重试
func TestWriteRetrySkips4xx(t *testing.T) {
	var attempts int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte("bad request"))
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.URL, true)
	err := c.Write(context.Background(), []Metric{{Name: "test_metric", Value: 1}})
	if err == nil {
		t.Fatal("Write should fail on 400")
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Fatalf("4xx must not be retried, got %d attempts", got)
	}
}

// TestTimeoutInjection 超时从构造参数注入（默认 30s；显式配置生效）（REQ-F3）
func TestTimeoutInjection(t *testing.T) {
	// 向后兼容构造函数：默认 30s / 重试 2 次
	def := NewClient("", "", true)
	if def.QueryTimeout() != 30*time.Second {
		t.Fatalf("default timeout = %v, want 30s", def.QueryTimeout())
	}
	if def.WriteRetry() != 2 {
		t.Fatalf("default write retry = %d, want 2", def.WriteRetry())
	}

	// 显式注入
	c := NewClientWithOptions("", "", true, ClientOptions{
		QueryTimeout: 1500 * time.Millisecond,
		WriteRetry:   1,
	})
	if c.QueryTimeout() != 1500*time.Millisecond {
		t.Fatalf("injected timeout = %v, want 1500ms", c.QueryTimeout())
	}
	if c.WriteRetry() != 1 {
		t.Fatalf("injected write retry = %d, want 1", c.WriteRetry())
	}

	// 零值选项回退默认
	z := NewClientWithOptions("", "", true, ClientOptions{})
	if z.QueryTimeout() != 30*time.Second || z.WriteRetry() != 2 {
		t.Fatalf("zero options should fall back to defaults, got timeout=%v retry=%d",
			z.QueryTimeout(), z.WriteRetry())
	}

	// 行为断言：服务器慢响应 + 50ms 超时 → 请求以超时失败
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	slow := NewClientWithOptions(srv.URL, srv.URL, true, ClientOptions{QueryTimeout: 50 * time.Millisecond})
	if _, err := slow.Query(context.Background(), "up"); err == nil {
		t.Fatal("Query should fail with injected 50ms timeout against slow server")
	} else if !strings.Contains(err.Error(), "Client.Timeout") && !strings.Contains(err.Error(), "deadline exceeded") {
		t.Fatalf("expected timeout error, got: %v", err)
	}

	// 足够大的超时则正常返回
	quick := NewClient(srv.URL, srv.URL, true) // 30s 默认 > 300ms 睡眠
	start := time.Now()
	if _, err := quick.Query(context.Background(), "up"); err != nil {
		t.Fatalf("Query should succeed with default timeout: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Query took too long: %v", elapsed)
	}
}

// TestWritePayloadPreserved 写入 payload 格式保持不变（app 标签注入 + 标签值转义）
func TestWritePayloadPreserved(t *testing.T) {
	var gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		gotBody = string(body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	c := NewClient(srv.URL, srv.URL, true)
	err := c.Write(context.Background(), []Metric{
		{Name: "test_metric", Value: 42, Labels: map[string]string{"topic": "t\"x"}},
	})
	if err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	if !strings.Contains(gotBody, `test_metric{app="kmanager",topic="t\"x"} 42`) {
		t.Fatalf("payload format changed, got body: %q", gotBody)
	}
}

// TestDisabledClientBehavior enabled=false 时写跳过、查询报错（行为保持）
func TestDisabledClientBehavior(t *testing.T) {
	c := NewClient("", "", false)
	if err := c.Write(context.Background(), []Metric{{Name: "m", Value: 1}}); err != nil {
		t.Fatalf("disabled Write should be a no-op, got: %v", err)
	}
	if _, err := c.Query(context.Background(), "up"); err == nil ||
		!strings.Contains(err.Error(), "victoriametrics is not enabled") {
		t.Fatalf("disabled Query should return explicit error, got: %v", err)
	}
	if err := c.HealthCheck(context.Background()); err != nil {
		t.Fatalf("disabled HealthCheck should be a no-op, got: %v", err)
	}
}
