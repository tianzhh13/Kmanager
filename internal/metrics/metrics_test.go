package metrics

import (
	"strings"
	"sync"
	"testing"
)

// newTestRegistry 用独立注册表隔离全局状态：本包构造函数注册到 Default()，
// 测试通过重置 Default 保证幂等。
func resetDefault(t *testing.T) {
	t.Helper()
	Default().Reset()
	t.Cleanup(func() { Default().Reset() })
}

// TestCounterRender Task 12.1：计数器渲染为合法 Prometheus 文本（HELP/TYPE/样本行）。
func TestCounterRender(t *testing.T) {
	resetDefault(t)
	c := NewCounter("kmanager_test_total", "test counter", map[string]string{"app": "kmanager"})
	c.With(map[string]string{"route": "/a"}).Add(2)
	c.With(map[string]string{"route": "/a"}).Add(3) // 同序列累加
	c.With(map[string]string{"route": "/b"}).Add(1)
	c.Add(1) // 空附加标签 → 仅 const labels

	out := RenderPrometheus()
	wantLines := []string{
		`# HELP kmanager_test_total test counter`,
		`# TYPE kmanager_test_total counter`,
		`kmanager_test_total{app="kmanager"} 1`,
		`kmanager_test_total{app="kmanager",route="/a"} 5`,
		`kmanager_test_total{app="kmanager",route="/b"} 1`,
	}
	for _, w := range wantLines {
		if !strings.Contains(out, w+"\n") {
			t.Errorf("missing line %q in:\n%s", w, out)
		}
	}
	if strings.Count(out, "kmanager_test_total{") != 3 {
		t.Errorf("want 3 series lines, got:\n%s", out)
	}
}

// TestGaugeRender Task 12.1：仪表 Set/Add 覆盖语义。
func TestGaugeRender(t *testing.T) {
	resetDefault(t)
	g := NewGauge("kmanager_gauge_x", "", nil)
	g.Set(7)
	g.Set(9) // 覆盖
	h := g.With(map[string]string{"n": "1"})
	h.Add(-4)
	out := RenderPrometheus()
	if !strings.Contains(out, "# TYPE kmanager_gauge_x gauge\n") || strings.Contains(out, "HELP kmanager_gauge_x") {
		t.Errorf("help omitted when empty, type present:\n%s", out)
	}
	if !strings.Contains(out, `kmanager_gauge_x 9`) || !strings.Contains(out, `kmanager_gauge_x{n="1"} -4`) {
		t.Errorf("gauge values wrong:\n%s", out)
	}
}

// TestHistogramCumulativeBuckets Task 12.1：直方图桶为累计值 + sum/count + +Inf。
func TestHistogramCumulativeBuckets(t *testing.T) {
	resetDefault(t)
	h := NewHistogram("kmanager_hist_seconds", "latency", []float64{0.1, 0.5, 1}, nil)
	h.Observe(0.05) // le=0.1,+Inf
	h.Observe(0.2)  // le=0.5,+Inf
	h.Observe(0.8)  // le=1,+Inf
	h.Observe(5)    // 仅 +Inf

	out := RenderPrometheus()
	checks := []string{
		`kmanager_hist_seconds_bucket{le="0.1"} 1`,
		`kmanager_hist_seconds_bucket{le="0.5"} 2`,
		`kmanager_hist_seconds_bucket{le="1"} 3`,
		`kmanager_hist_seconds_bucket{le="+Inf"} 4`,
		`kmanager_hist_seconds_count 4`,
		`kmanager_hist_seconds_sum 6.05`,
	}
	for _, w := range checks {
		if !strings.Contains(out, w) {
			t.Errorf("missing %q in:\n%s", w, out)
		}
	}
}

// TestLabelValueEscape Task 12.1：标签值转义（引号/反斜杠/换行），防渲染注入。
func TestLabelValueEscape(t *testing.T) {
	resetDefault(t)
	c := NewCounter("kmanager_esc_total", "", nil)
	c.With(map[string]string{"u": `a"b\c`}).Add(1)
	out := RenderPrometheus()
	if !strings.Contains(out, `kmanager_esc_total{u="a\"b\\c"} 1`) {
		t.Errorf("label not escaped:\n%s", out)
	}
}

// TestConcurrentAdd Task 12.1：并发安全（-race 下验证无数据竞争且计数精确）。
func TestConcurrentAdd(t *testing.T) {
	resetDefault(t)
	c := NewCounter("kmanager_conc_total", "", nil)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h := c.With(map[string]string{"w": "x"})
			for j := 0; j < 500; j++ {
				h.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := c.With(map[string]string{"w": "x"}); got.Value() != 8000 {
		t.Fatalf("concurrent counter = %v, want 8000", got.Value())
	}
}
