package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// TestGinMetricsMiddleware Task 12.2：中间件埋点计数增长、route 取全路由模板、未匹配归一化。
func TestGinMetricsMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ResetForTest()
	t.Cleanup(ResetForTest)

	r := gin.New()
	r.Use(GinMetricsMiddleware())
	r.GET("/kmanager/api/v1/clusters/:id", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"ok": true})
	})
	r.GET("/kmanager/metrics", RenderHandlerFunc())

	// 业务请求（不同 :id 不得产生不同 route 标签）
	for i := 0; i < 3; i++ {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/kmanager/api/v1/clusters/"+string(rune('a'+i)), nil)
		r.ServeHTTP(w, req)
	}
	// 未匹配路径
	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/nope", nil))

	// 抓取 /metrics
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/kmanager/metrics", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", w.Code)
	}
	ct := w.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("Content-Type = %q, want text/plain", ct)
	}
	body := w.Body.String()

	// 同一路由模板聚合为一条序列，计数=3
	if !strings.Contains(body, `kmanager_http_requests_total{code="200",method="GET",route="/kmanager/api/v1/clusters/:id"} 3`) {
		t.Errorf("want aggregated count line in:\n%s", body)
	}
	// 未匹配路由归一化
	if !strings.Contains(body, `kmanager_http_requests_total{code="404",method="DELETE",route="<unmatched>"} 1`) {
		t.Errorf("want unmatched route line in:\n%s", body)
	}
	// 直方图已记录
	if !strings.Contains(body, "kmanager_http_request_duration_seconds_count") {
		t.Errorf("want duration histogram in:\n%s", body)
	}
}

// TestBuildSelfMetrics Task 12.3：注册表内容 → victoriametrics.Metric 转换 + 附加标签合并。
func TestBuildSelfMetrics(t *testing.T) {
	ResetForTest()
	t.Cleanup(ResetForTest)

	VMQueryFailed.With(map[string]string{"query": "range"}).Add(2)
	metrics := BuildSelfMetrics(map[string]string{"app": "kmanager"})
	if len(metrics) == 0 {
		t.Fatal("BuildSelfMetrics returned nothing")
	}
	var found bool
	for _, m := range metrics {
		if m.Name == "kmanager_vm_query_failed_total" && m.Value == 2 && m.Labels["app"] == "kmanager" && m.Labels["query"] == "range" {
			found = true
		}
		for k, v := range m.Labels {
			if strings.ContainsAny(k, " \t") || v == "" {
				t.Fatalf("bad label pair %s=%q on %s", k, v, m.Name)
			}
		}
	}
	if !found {
		t.Fatalf("vm_query_failed sample missing in %+v", metrics)
	}
}
