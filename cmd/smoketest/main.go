//go:build smoke

// 临时冒烟验证（Task 14.1 / Phase 2 集成演练）：
//  1. 真实 router.Setup —— /kmanager/health 组件探测（DB down、VM down → degraded/503）、
//     /kmanager/metrics 自指标暴露（REQ-E2）。
//  2. monitor.Handler.BatchQueryMetrics —— 假 VM（httptest）驱动：
//     去重（REQ-A1）/ 缓存命中不二次打上游（REQ-A2）/ 错误不入缓存（REQ-A3）/
//     topic 权限 fail-closed（REQ-B5）/ 未注册 key 拒绝（REQ-B1）。
// 本文件仅验证用，不参与常规构建（-tags smoke），Task 17 收尾时删除。
package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/gin-gonic/gin"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"

	"kafka-management-platform/internal/config"
	"kafka-management-platform/internal/middleware"
	platformmetrics "kafka-management-platform/internal/metrics"
	"kafka-management-platform/internal/router"
	"kafka-management-platform/internal/service/monitor"
	"kafka-management-platform/pkg/victoriametrics"
)

func main() {
	gin.SetMode(gin.ReleaseMode)

	// ---------- Part 1: router health/metrics（全 down 环境） ----------
	connector, err := mysqldriver.NewConnector(&mysqldriver.Config{
		Addr: "127.0.0.1:1", User: "root", Passwd: "x", DBName: "kafka_management",
	})
	if err != nil {
		fmt.Println("new connector:", err)
		os.Exit(1)
	}
	pool := sql.OpenDB(connector)
	db, err := gorm.Open(mysql.New(mysql.Config{
		Conn:                      pool,
		SkipInitializeWithVersion: true,
		DisableDatetimePrecision:  true,
	}), &gorm.Config{DisableAutomaticPing: true})
	if err != nil {
		fmt.Println("gorm open:", err)
		os.Exit(1)
	}

	cfg, err := config.Load()
	if err != nil {
		fmt.Println("config load:", err)
		os.Exit(1)
	}
	cfg.VictoriaMetrics.Enabled = true
	cfg.VictoriaMetrics.QueryURL = "http://127.0.0.1:1"
	cfg.VictoriaMetrics.WriteURL = "http://127.0.0.1:1/api/v1/import/prometheus"
	cfg.VictoriaMetrics.QueryTimeout = 2

	r := router.Setup(cfg, db)

	for _, p := range []string{"/kmanager/health", "/kmanager/nope"} {
		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", p, nil))
	}

	w := httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", "/kmanager/health", nil))
	fmt.Printf("[P1] HEALTH status=%d body=%s\n", w.Code, w.Body.String())

	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest("GET", "/kmanager/metrics", nil))
	fmt.Printf("[P1] METRICS status=%d ctype=%s\n", w.Code, w.Header().Get("Content-Type"))
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if strings.HasPrefix(line, "kmanager_http_requests_total") {
			fmt.Println("     ", line)
		}
	}

	// ---------- Part 2: BatchQueryMetrics V2 契约（假 VM） ----------
	var upstreamHits int64
	fakeVM := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		atomic.AddInt64(&upstreamHits, 1)
		q := req.URL.Query().Get("query")
		if strings.Contains(q, "secret_topic") {
			// 模拟上游业务失败信封（status!=success）→ 应映射 error 且不缓存
			rw.Header().Set("Content-Type", "application/json")
			rw.Write([]byte(`{"status":"error","errorType":"bad_data","error":"boom"}`))
			return
		}
		// 慢响应制造并发窗口：让去重断言不被缓存命中掩盖
		time.Sleep(150 * time.Millisecond)
		rw.Header().Set("Content-Type", "application/json")
		rw.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"fake"},"values":[[1700000000,"1"]]}]}}`))
	}))
	defer fakeVM.Close()

	vmClient := victoriametrics.NewClientWithOptions(
		fakeVM.URL+"/api/v1/import/prometheus", fakeVM.URL, true,
		victoriametrics.ClientOptions{QueryTimeout: 5 * time.Second, WriteRetry: 0},
	)
	svc := monitor.NewService(nil, nil, vmClient, "./kerberos")
	// topicPerm=nil：所有含 topic 参数的 key fail-closed → forbidden
	h := monitor.NewHandler(svc)

	engine := gin.New()
	group := engine.Group("/api/v1")
	group.Use(func(c *gin.Context) { c.Set(middleware.ContextKeyUserID, int64(1)); c.Next() })
	group.POST("/metrics/batch-query/:id", h.BatchQueryMetrics)

	post := func(body string) map[string]interface{} {
		w := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/api/v1/metrics/batch-query/7", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		engine.ServeHTTP(w, req)
		if w.Code != 200 {
			return map[string]interface{}{"_status": w.Code, "_body": w.Body.String()}
		}
		var out map[string]interface{}
		_ = json.Unmarshal(w.Body.Bytes(), &out)
		return out
	}

	// A1 去重 + B5 fail-closed：带 topic 参数的 key（produce_rate）在 topicPerm=nil 时
	// 一律 forbidden——a/b 不触上游；无 topic 的 globalPartition 执行一次。
	before := atomic.LoadInt64(&upstreamHits)
	res := post(`{"queries":[
		{"id":"a","key":"produce_rate","start":1700000000,"end":1700003600,"step":"5m","args":{"topic":"t1"}},
		{"id":"b","key":"produce_rate","start":1700000000,"end":1700003600,"step":"5m","args":{"topic":"t1"}},
		{"id":"c","key":"no_such_key","start":1700000000,"end":1700003600,"step":"5m"},
		{"id":"d","key":"globalPartition","start":1700000000,"end":1700003600,"step":"5m"}
	]}`)
	hits := atomic.LoadInt64(&upstreamHits) - before
	results := res["results"].(map[string]interface{})
	fmt.Printf("[P2] b5-failclosed+dedup: upstreamHits=%d (expect 1: a/b forbidden, c bad_request, d 唯一成功查询)\n", hits)
	fmt.Printf("     a=%v c=%v\n", results["a"], results["c"])

	// A1 真去重：instant 双 id 同 promql → 并发下仅 1 次上游调用（缓存未入窗，靠 pendingByKey）
	before = atomic.LoadInt64(&upstreamHits)
	res = post(`{"queries":[
		{"id":"x1","key":"globalPartition","start":1700000000,"end":1700003600,"step":"60s","instant":true},
		{"id":"x2","key":"globalPartition","start":1700000000,"end":1700003600,"step":"60s","instant":true}
	]}`)
	hits = atomic.LoadInt64(&upstreamHits) - before
	results = res["results"].(map[string]interface{})
	fmt.Printf("[P2] dedup-instant: upstreamHits=%d x1.status=%v x2.status=%v (expect 1 / success / success)\n", hits, statusOf(results["x1"]), statusOf(results["x2"]))

	// A3 错误不入缓存：topic key forbidden（不触上游）→ 第二次仍拒绝且 hits=0；
	// 真实 upstream error 不缓存由 batch_query_test.go TestBatchQueryErrorNotCached 覆盖
	before = atomic.LoadInt64(&upstreamHits)
	res = post(`{"queries":[{"id":"e","key":"produce_rate","start":1700000000,"end":1700003600,"step":"5m","args":{"topic":"secret_topic"}}]}`)
	first := atomic.LoadInt64(&upstreamHits) - before
	res = post(`{"queries":[{"id":"e2","key":"produce_rate","start":1700000000,"end":1700003600,"step":"5m","args":{"topic":"secret_topic"}}]}`)
	results = res["results"].(map[string]interface{})
	fmt.Printf("[P2] a3-reject-notcached: hits1=%d (expect 0, forbidden 不打上游), e2=%v\n", first, results["e2"])

	// A2 success 缓存命中：globalPartition 第二次不再打上游
	before = atomic.LoadInt64(&upstreamHits)
	res = post(`{"queries":[{"id":"f","key":"globalPartition","start":1700000000,"end":1700003600,"step":"5m"}]}`)
	fmt.Printf("[P2] cache-hit: extraHits=%d (expect 0, status=%v)\n", atomic.LoadInt64(&upstreamHits)-before, statusOf(res["results"].(map[string]interface{})["f"]))

	// 超限：51 条 queries → 整体 400
	var many strings.Builder
	many.WriteString(`{"queries":[`)
	for i := 0; i < 51; i++ {
		if i > 0 {
			many.WriteString(",")
		}
		fmt.Fprintf(&many, `{"id":"q%d","key":"globalPartition","start":1700000000,"end":1700003600,"step":"5m"}`, i)
	}
	many.WriteString(`]}`)
	res = post(many.String())
	fmt.Printf("[P2] limit-51: %v\n", res["_status"])

	// step 白名单非法 → 该条 bad_request，其余不受影响（partial-success）
	res = post(`{"queries":[
		{"id":"g","key":"globalPartition","start":1700000000,"end":1700003600,"step":"7x"},
		{"id":"h","key":"globalPartition","start":1700000000,"end":1700003600,"step":"5m"}
	]}`)
	results = res["results"].(map[string]interface{})
	fmt.Printf("[P2] partial: g=%v h.status=%v\n", results["g"], statusOf(results["h"]))

	fmt.Printf("[P2] selfmetrics: /kmanager/metrics 暴露的 http 计数行数=%d (expect >0)\n", countMetricLines())

	fmt.Println("SMOKE DONE")
}

// countMetricLines 统计自指标渲染输出中 kmanager_http_requests_total 样本行数（REQ-E1）
func countMetricLines() int {
	body := platformmetrics.RenderPrometheus()
	n := 0
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, "kmanager_http_requests_total{") {
			fmt.Println("      ", line)
			n++
		}
	}
	return n
}

func statusOf(v interface{}) interface{} {
	if m, ok := v.(map[string]interface{}); ok {
		return m["status"]
	}
	return "?"
}
