package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"kafka-management-platform/internal/middleware"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/pkg/victoriametrics"

	"github.com/gin-gonic/gin"
)

// stubTopicPerm REQ-B5 语义测试桩
type stubTopicPerm struct {
	allow bool
	calls atomic.Int32
}

func (s *stubTopicPerm) CheckTopicPermission(_ context.Context, _, _ int64, _ string) (bool, error) {
	s.calls.Add(1)
	return s.allow, nil
}

// newBatchSvc 构造 VM 指向 vmURL 的监控 Service
func newBatchService(t *testing.T, vmURL string) *Service {
	t.Helper()
	repo := &metricsClusterRepoStub{cluster: &models.Cluster{
		ClusterID:        3,
		ClusterName:      "test-cluster",
		BootstrapServers: "127.0.0.1:1",
		AuthType:         models.AuthTypeNone,
	}}
	vmClient := victoriametrics.NewClient(vmURL, vmURL, true)
	return NewService(repo, nil, vmClient, "")
}

// runBatch 以 cluster=3、userID=7 执行一次批量查询
func runBatch(t *testing.T, h *Handler, body string) (int, map[string]json.RawMessage) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/metrics/batch-query/3", strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Params = gin.Params{{Key: "id", Value: "3"}}
	c.Set(middleware.ContextKeyUserID, int64(7))
	h.BatchQueryMetrics(c)

	var resp struct {
		Results map[string]json.RawMessage `json:"results"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("bad response shape: %v; body=%s", err, w.Body.String())
	}
	return w.Code, resp.Results
}

// assertErr 断言单条结果是 errorType 的错误信封
func assertErr(t *testing.T, raw json.RawMessage, want string) {
	t.Helper()
	var env batchQueryError
	if err := json.Unmarshal(raw, &env); err != nil {
		t.Fatalf("not an error envelope: %s", raw)
	}
	if env.Status != "error" || env.ErrorType != want {
		t.Fatalf("got %s, want {status:error,errorType:%s}", raw, want)
	}
}

// TestBatchQueryErrorNotCached REQ-A3：上游失败不进缓存；恢复后重新查询；仅 success 入缓存
func TestBatchQueryErrorNotCached(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}))
	defer server.Close()
	handler := NewHandler(newBatchService(t, server.URL))

	body := `{"queries":[{"id":"lagTrend","key":"lagTrend","start":1000,"end":4000,"step":"30s","instant":false}]}`

	// 第一次：VM 500 → 该条 upstream error（整体仍 200）
	code1, r1 := runBatch(t, handler, body)
	if code1 != 200 {
		t.Fatalf("first status = %d, want 200（部分成功模型）", code1)
	}
	assertErr(t, r1["lagTrend"], "upstream")

	// 第二次：VM 已恢复，错误未缓存 → 重新打到 VM 且成功
	code2, r2 := runBatch(t, handler, body)
	if code2 != 200 {
		t.Fatalf("second status = %d", code2)
	}
	if strings.Contains(string(r2["lagTrend"]), `"errorType"`) {
		t.Fatalf("after recovery should succeed: %s", r2["lagTrend"])
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("VM hits = %d, want 2（错误结果不得进缓存）", got)
	}

	// 第三次：成功结果已入缓存 → 不再打 VM
	code3, _ := runBatch(t, handler, body)
	if code3 != 200 {
		t.Fatalf("third status = %d", code3)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("VM hits after cached success = %d, want 2", got)
	}
}

// TestBatchQueryLimits REQ-B3：未注册 key/非法 step/点数超限/倒挂范围 → 单条 bad_request；>50 条/空/重复 id → 整体 400
func TestBatchQueryLimits(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}))
	defer server.Close()
	handler := NewHandler(newBatchService(t, server.URL))

	// 未注册 key → 该条 bad_request
	code, results := runBatch(t, handler,
		`{"queries":[{"id":"u","key":"noSuchKey","start":1000,"end":4000,"step":"30s"}]}`)
	if code != 200 {
		t.Fatalf("unknown key status = %d, want 200", code)
	}
	assertErr(t, results["u"], "bad_request")

	// 非法 step（仅允许 ^\d+(s|m|h|d)$ 且 ≥10s）
	_, results = runBatch(t, handler,
		`{"queries":[{"id":"s","key":"lagTrend","start":1000,"end":4000,"step":"7"}]}`)
	assertErr(t, results["s"], "bad_request")

	// 点数超限：40000s / 10s = 4000 点 > 2000
	_, results = runBatch(t, handler,
		`{"queries":[{"id":"p","key":"lagTrend","start":1000,"end":41000,"step":"10s"}]}`)
	assertErr(t, results["p"], "bad_request")

	// 时间范围倒挂 → bad_request
	_, results = runBatch(t, handler,
		`{"queries":[{"id":"rev","key":"lagTrend","start":4000,"end":1000,"step":"30s"}]}`)
	assertErr(t, results["rev"], "bad_request")

	// >64 条 → 整体 400（上限 2026-12-11 由 50 提至 64：BrokerMonitor 实际发送 53 条）
	var tooMany strings.Builder
	tooMany.WriteString(`{"queries":[`)
	for i := 0; i < 65; i++ {
		if i > 0 {
			tooMany.WriteString(",")
		}
		tooMany.WriteString(fmt.Sprintf(`{"id":"q%d","key":"lagTrend","start":1000,"end":4000,"step":"30s"}`, i))
	}
	tooMany.WriteString(`]}`)
	if code, _ := runBatch(t, handler, tooMany.String()); code != 400 {
		t.Fatalf("65 queries status = %d, want 400", code)
	}

	// BrokerMonitor 实际条数（53）必须通过上限校验（hotfix 回归：曾因 50 上限整批 400）
	var brokerSize strings.Builder
	brokerSize.WriteString(`{"queries":[`)
	for i := 0; i < 53; i++ {
		if i > 0 {
			brokerSize.WriteString(",")
		}
		brokerSize.WriteString(fmt.Sprintf(`{"id":"k%d","key":"lagTrend","start":1000,"end":4000,"step":"30s"}`, i))
	}
	brokerSize.WriteString(`]}`)
	if code, _ := runBatch(t, handler, brokerSize.String()); code != 200 {
		t.Fatalf("53 queries (BrokerMonitor size) must not exceed limit, got status %d", code)
	}

	// 空 queries → 400
	if code, _ := runBatch(t, handler, `{"queries":[]}`); code != 400 {
		t.Fatalf("empty queries status = %d, want 400", code)
	}

	// 重复 id → 整体 400
	dup := `{"queries":[` +
		`{"id":"a","key":"lagTrend","start":1000,"end":4000,"step":"30s"},` +
		`{"id":"a","key":"lagTrend","start":5000,"end":8000,"step":"30s"}]}`
	if code, _ := runBatch(t, handler, dup); code != 400 {
		t.Fatalf("duplicate id status = %d, want 400", code)
	}
}

// TestBatchQueryTopicForbidden REQ-B5：未授权 topic 单条 forbidden，其余条继续；nil topicPerm fail-closed
func TestBatchQueryTopicForbidden(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}))
	defer server.Close()

	perm := &stubTopicPerm{allow: false}
	handler := NewHandler(newBatchService(t, server.URL), perm)

	// tm：带 topic（未授权 → forbidden）；ok：无 topic 参数（不受影响，部分成功模型）
	body := `{"queries":[` +
		`{"id":"tm","key":"produce_rate","start":1000,"end":4000,"step":"30s","args":{"topic":"t1"}},` +
		`{"id":"ok","key":"lagTrend","start":1000,"end":4000,"step":"30s"}]}`
	code, results := runBatch(t, handler, body)
	if code != 200 {
		t.Fatalf("status = %d, want 200", code)
	}
	assertErr(t, results["tm"], "forbidden")
	if strings.Contains(string(results["ok"]), `"errorType"`) {
		t.Fatalf("non-topic query should succeed: %s", results["ok"])
	}
	if got := perm.calls.Load(); got != 1 {
		t.Fatalf("permission calls = %d, want 1", got)
	}

	// fail-closed：未注入 topicPerm → topic 查询一律 forbidden
	handlerNoPerm := NewHandler(newBatchService(t, server.URL))
	_, results2 := runBatch(t, handlerNoPerm,
		`{"queries":[{"id":"tm2","key":"produce_rate","start":1000,"end":4000,"step":"30s","args":{"topic":"t1"}}]}`)
	assertErr(t, results2["tm2"], "forbidden")
}

// TestBatchQueryClusterInjection REQ-B2：客户端 args.cluster 被路由 :id 覆盖
func TestBatchQueryClusterInjection(t *testing.T) {
	var mu sync.Mutex
	var lastQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lastQuery = r.URL.Query().Get("query")
		mu.Unlock()
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}))
	defer server.Close()

	handler := NewHandler(newBatchService(t, server.URL))
	body := `{"queries":[{"id":"co","key":"lagTrend","start":5000,"end":8000,"step":"30s","args":{"cluster":"999"}}]}`
	code, results := runBatch(t, handler, body)
	if code != 200 {
		t.Fatalf("status = %d", code)
	}
	if strings.Contains(string(results["co"]), `"errorType"`) {
		t.Fatalf("query should succeed: %s", results["co"])
	}
	mu.Lock()
	q := lastQuery
	mu.Unlock()
	if !strings.Contains(q, `cluster_id="3"`) || strings.Contains(q, `cluster_id="999"`) {
		t.Fatalf("rendered = %s, want cluster_id=3（路由 :id 优先）", q)
	}
}

// TestBatchQueryInstantIgnoresWindow instant 查询忽略 start/end/step
func TestBatchQueryInstantIgnoresWindow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"success","data":{"result":[]}}`))
	}))
	defer server.Close()
	handler := NewHandler(newBatchService(t, server.URL))

	code, results := runBatch(t, handler,
		`{"queries":[{"id":"inst","key":"topicPartitions","instant":true}]}`)
	if code != 200 {
		t.Fatalf("status = %d", code)
	}
	if strings.Contains(string(results["inst"]), `"errorType"`) {
		t.Fatalf("instant query should succeed: %s", results["inst"])
	}
}
