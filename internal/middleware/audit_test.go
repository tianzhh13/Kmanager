package middleware

import "testing"

// shouldAudit 降噪规则（2026-12-21 审计增强）
func TestShouldAudit(t *testing.T) {
	cases := []struct {
		method, path string
		want         bool
	}{
		// 只读 GET 默认不记录
		{"GET", "/kmanager/api/v1/dashboard/overview", false},
		{"GET", "/kmanager/api/v1/inspections", false},
		{"GET", "/kmanager/api/v1/audit-logs", false},
		{"GET", "/kmanager/api/v1/users", false},
		{"GET", "/kmanager/api/v1/auth/me", false},
		{"GET", "/kmanager/api/v1/metrics/cluster/1", false},
		{"HEAD", "/kmanager/api/v1/clusters", false},
		{"OPTIONS", "/kmanager/api/v1/clusters", false},
		// 敏感读保留
		{"GET", "/kmanager/api/v1/clusters/1/topics/t1/messages", true},
		{"GET", "/kmanager/api/v1/audit-logs/export", true},
		{"GET", "/kmanager/api/v1/auth/sso/oidc/callback", true},
		// 监控批量查询：POST 但只读语义，排除
		{"POST", "/kmanager/api/v1/metrics/batch-query/1", false},
		// 写操作全记录
		{"POST", "/kmanager/api/v1/auth/login", true},
		{"POST", "/kmanager/api/v1/auth/logout", true},
		{"POST", "/kmanager/api/v1/inspections", true},
		{"PUT", "/kmanager/api/v1/clusters/1", true},
		{"DELETE", "/kmanager/api/v1/clusters/1/topics/t1", true},
		{"PATCH", "/kmanager/api/v1/users/2", true},
	}
	for _, c := range cases {
		if got := shouldAudit(c.method, c.path); got != c.want {
			t.Errorf("shouldAudit(%s %s) = %v, want %v", c.method, c.path, got, c.want)
		}
	}
}

// getResourceType 新增资源类型映射
func TestGetResourceTypeNew(t *testing.T) {
	cases := map[string]string{
		"/kmanager/api/v1/inspections":       "inspection",
		"/kmanager/api/v1/consumer-groups":   "consumer_group",
		"/kmanager/api/v1/tickets":           "ticket",
		"/kmanager/api/v1/host-mappings":     "host_mapping",
		"/kmanager/api/v1/auth/login":        "auth",
		"/kmanager/api/v1/clusters/1/topics": "cluster",
		"/kmanager/api/v1/audit-logs":        "audit_log",
		"/kmanager/api/v1/something-unknown": "system",
	}
	for path, want := range cases {
		if got := getResourceType(path); got != want {
			t.Errorf("getResourceType(%s) = %s, want %s", path, got, want)
		}
	}
}
