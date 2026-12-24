package middleware

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"kafka-management-platform/internal/service/audit"

	"github.com/gin-gonic/gin"
)

const auditChannelSize = 1000

// auditTask 审计日志写入任务
type auditTask struct {
	ctx     context.Context
	request *audit.LogRequest
}

// AuditMiddleware 审计日志中间件
func AuditMiddleware(auditSvc *audit.Service) gin.HandlerFunc {
	// 创建带缓冲的 channel
	ch := make(chan *auditTask, auditChannelSize)

	// 启动后台 worker
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go auditWorker(ch, auditSvc, &wg)
	}

	return func(c *gin.Context) {
		// 审计范围（2026-12-21 降噪）：只读 GET 默认不记录（保留消息查询/导出/SSO 等敏感读），
		// 监控批量查询（POST 但只读语义）显式排除
		if !shouldAudit(c.Request.Method, c.Request.URL.Path) {
			c.Next()
			return
		}

		// 记录请求开始时间
		startTime := time.Now()

		// 只对写操作（POST/PUT/DELETE/PATCH）读取请求体，GET/OPTIONS/HEAD 跳过
		var requestBody []byte
		method := c.Request.Method
		if c.Request.Body != nil && (method == "POST" || method == "PUT" || method == "DELETE" || method == "PATCH") {
			requestBody, _ = io.ReadAll(io.LimitReader(c.Request.Body, 64*1024))
			c.Request.Body = io.NopCloser(bytes.NewBuffer(requestBody))
		}

		// 注入变更前后值捕获容器（业务 service 通过 audit.SetBefore/SetAfter 写入）
		c.Request = c.Request.WithContext(audit.WithChangeCapture(c.Request.Context()))

		// 处理请求
		c.Next()

		// 记录请求完成时间
		duration := time.Since(startTime)

		// 获取用户信息
		userID := GetUserID(c)
		username := GetUsername(c)

		// 确定操作类型
		action := c.Request.Method + " " + c.FullPath()
		if c.FullPath() == "" {
			action = c.Request.Method + " " + c.Request.URL.Path
		}

		// 确定资源类型
		resourceType := getResourceType(c.FullPath())

		// 构建审计日志详情
		details := map[string]interface{}{
			"method":     c.Request.Method,
			"path":       c.Request.URL.Path,
			"query":      c.Request.URL.Query(),
			"duration":   duration.Milliseconds(),
			"status":     c.Writer.Status(),
			"client_ip":  c.ClientIP(),
			"user_agent": c.Request.UserAgent(),
		}

		// 添加请求体（如果存在），并对敏感路由进行脱敏处理
		if len(requestBody) > 0 {
			sanitizedBody := sanitizeRequestBody(c.Request.URL.Path, requestBody)
			details["request_body"] = string(sanitizedBody)
		}

		// 变更前后值（业务 service 通过捕获容器写入，2026-12-21 审计增强）
		if before, after, hasChange := audit.GetChangeCapture(c.Request.Context()); hasChange {
			if before != nil {
				details["before"] = before
			}
			if after != nil {
				details["after"] = after
			}
		}

		status := "success"
		if c.Writer.Status() >= 400 {
			status = "failed"
		}

		// 非阻塞发送到 channel，满则丢弃（防止阻塞请求）
		task := &auditTask{
			ctx: context.Background(), // 使用独立 context，不随请求取消
			request: &audit.LogRequest{
				UserID:       userID,
				Username:     username,
				Action:       action,
				ResourceType: resourceType,
				ResourceID:   c.Param("id"),
				Details:      details,
				IPAddress:    c.ClientIP(),
				UserAgent:    c.Request.UserAgent(),
				Status:       status,
			},
		}
		select {
		case ch <- task:
		default:
			// 丢失点 1：channel 满 → 兜底落盘（替代原直接丢弃，2026-12-21）
			if err := auditSvc.WriteFallback(task.request); err != nil {
				log.Printf("[AuditMiddleware] Channel full AND fallback failed, audit log dropped: action=%s err=%v", action, err)
			} else {
				log.Printf("[AuditMiddleware] Channel full, audit log spooled to fallback file: action=%s", action)
			}
		}
	}
}

// shouldAudit 审计范围判定（纯函数便于单测）：
//   - GET/HEAD/OPTIONS 只读默认不记录；保留敏感读：消息查询(/messages)、导出(/export)、SSO 回调
//   - POST /metrics/batch-query 为只读语义的高频噪音，显式排除
//   - 其余写操作（POST/PUT/DELETE/PATCH）全部记录
func shouldAudit(method, path string) bool {
	switch method {
	case "GET", "HEAD", "OPTIONS":
		return strings.Contains(path, "/messages") ||
			strings.Contains(path, "/export") ||
			strings.Contains(path, "/auth/sso")
	case "POST":
		return !strings.Contains(path, "/metrics/batch-query")
	default:
		return true
	}
}

// auditWorker 后台审计日志写入 worker
func auditWorker(ch <-chan *auditTask, auditSvc *audit.Service, wg *sync.WaitGroup) {
	defer wg.Done()
	for task := range ch {
		if err := auditSvc.Log(task.ctx, task.request); err != nil {
			log.Printf("[AuditMiddleware] Failed to log: %v, action=%s, resource=%s", err, task.request.Action, task.request.ResourceType)
		}
	}
}

// getResourceType 根据路径确定资源类型
func getResourceType(path string) string {
	switch {
	case strings.Contains(path, "/auth/"):
		return "auth"
	case strings.Contains(path, "/users"):
		return "user"
	case strings.Contains(path, "/clusters"):
		return "cluster"
	case strings.Contains(path, "/topics"):
		return "topic"
	case strings.Contains(path, "/acls"):
		return "acl"
	case strings.Contains(path, "/scram-users"):
		return "scram_user"
	case strings.Contains(path, "/metrics"):
		return "monitor"
	case strings.Contains(path, "/audit-logs"):
		return "audit_log"
	case strings.Contains(path, "/topic-permissions"):
		return "topic_permission"
	case strings.Contains(path, "/inspections"):
		return "inspection"
	case strings.Contains(path, "/consumer-groups"):
		return "consumer_group"
	case strings.Contains(path, "/tickets"):
		return "ticket"
	case strings.Contains(path, "/host-mappings"):
		return "host_mapping"
	default:
		return "system"
	}
}

// sanitizeRequestBody replaces sensitive fields with "******" for logging
func sanitizeRequestBody(path string, body []byte) []byte {
	if len(body) == 0 {
		return body
	}

	// Check if path matches sensitive patterns
	isSensitive := strings.Contains(path, "/api/v1/auth/login") ||
		strings.Contains(path, "/api/v1/auth/change-password") ||
		strings.Contains(path, "/api/v1/users/") ||
		strings.Contains(path, "/api/v1/clusters") ||
		strings.Contains(path, "/api/v1/scram-users")

	if !isSensitive {
		return body
	}

	// Try to parse as JSON
	var data map[string]interface{}
	if err := json.Unmarshal(body, &data); err != nil {
		// Not valid JSON, return as-is
		return body
	}

	// Fields to sanitize
	sensitiveFields := []string{"password", "scram_password", "new_password", "old_password"}

	// Replace sensitive fields
	for _, field := range sensitiveFields {
		if _, ok := data[field]; ok {
			data[field] = "******"
		}
	}

	// Re-serialize
	sanitized, err := json.Marshal(data)
	if err != nil {
		// If marshaling fails, return original
		return body
	}

	return sanitized
}
