package monitor

import (
	"context"
	"strings"
	"testing"
)

// Task 15.2 / REQ-B4：JMX Exporter URL 必须过 scheme 白名单，非 http/https 直接拒绝。
func TestValidateJMXExporterURL(t *testing.T) {
	good := []string{
		"http://broker1:7071",
		"https://jmx.example.com/metrics",
		"http://user:pass@broker1:7071", // userinfo 合法，凭据由 sanitize 处理
	}
	for _, u := range good {
		if err := ValidateJMXExporterURL(u); err != nil {
			t.Errorf("ValidateJMXExporterURL(%q) = %v, want nil", u, err)
		}
	}

	bad := map[string]string{
		"":                  "empty",
		"   ":               "blank",
		"file:///etc/passwd": "file scheme",
		"gopher://x:7071":   "gopher scheme",
		"jmx://broker:9999": "jmx scheme",
		"broker1:7071":      "no scheme",
		"http://":           "missing host",
	}
	for u, name := range bad {
		if err := ValidateJMXExporterURL(u); err == nil {
			t.Errorf("ValidateJMXExporterURL(%q) (%s) = nil, want error", u, name)
		}
	}
}

// FetchMetrics / HealthCheck 对非法 URL 必须快速失败，且不泄漏原始串以外的内容。
func TestJMXClientRejectsNonHTTPScheme(t *testing.T) {
	c := NewJMXClient("file:///etc/passwd")
	if _, err := c.FetchMetrics(context.Background()); err == nil || !strings.Contains(err.Error(), "unsupported") {
		t.Fatalf("FetchMetrics(file://) err = %v, want unsupported scheme", err)
	}
	if err := c.HealthCheck(context.Background()); err == nil {
		t.Fatal("HealthCheck(file://) = nil, want error")
	}
}

// 日志脱敏：错误信息里的 URL 不得携带明文凭据。
func TestSanitizeJMXURLStripsCredentials(t *testing.T) {
	if got := sanitizeJMXURL("http://admin:s3cret@broker1:7071"); got != "http://broker1:7071" {
		t.Errorf("sanitizeJMXURL = %q, want credentials stripped", got)
	}
	if got := sanitizeJMXURL("http://broker1:7071"); got != "http://broker1:7071" {
		t.Errorf("sanitizeJMXURL no-cred = %q, want unchanged", got)
	}
	if got := sanitizeJMXURL("::bad url"); got != "::bad url" {
		t.Errorf("sanitizeJMXURL unparseable = %q, want passthrough", got)
	}

	// MultiJMXClient 错误聚合路径同样要脱敏
	m := NewMultiJMXClient([]string{"http://u:p@127.0.0.1:1"})
	_, err := m.FetchAllBrokerMetrics(context.Background())
	if err == nil {
		t.Fatal("expected connection failure error")
	}
	if strings.Contains(err.Error(), "s3cret") || strings.Contains(err.Error(), "u:p@") {
		t.Errorf("error leaked credentials: %v", err)
	}
}
