package audit

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"

	"github.com/gin-gonic/gin"
)

var (
	// ErrInvalidUserID 无效的用户ID
	ErrInvalidUserID = errors.New("invalid user_id")
	// ErrInvalidUsername 无效的用户名
	ErrInvalidUsername = errors.New("invalid username")
	// ErrInvalidAction 无效的操作类型
	ErrInvalidAction = errors.New("invalid action")
	// ErrInvalidResourceType 无效的资源类型
	ErrInvalidResourceType = errors.New("invalid resource_type")
	// ErrInvalidStatus 无效的状态
	ErrInvalidStatus = errors.New("invalid status")
	// ErrFallbackDisabled 兜底落盘未启用
	ErrFallbackDisabled = errors.New("audit fallback disabled")
)

// ValidActions 有效的操作类型
var ValidActions = map[string]bool{
	// 认证
	"login":  true,
	"logout": true,
	// 用户管理
	"create_user":     true,
	"update_user":     true,
	"delete_user":     true,
	"disable_user":    true,
	"enable_user":     true,
	"update_password": true,
	// 集群管理
	"create_cluster":        true,
	"update_cluster":        true,
	"delete_cluster":        true,
	"test_connection":       true,
	"grant_cluster_access":  true,
	"revoke_cluster_access": true,
	"upload_keytab":         true,
	// Topic 管理
	"create_topic": true,
	"update_topic": true,
	"delete_topic": true,
	"sync_topics":  true,
	// ACL 管理
	"create_acl":       true,
	"delete_acl":       true,
	"batch_delete_acl": true,
	"sync_acls":        true,
	// SCRAM 用户管理
	"create_scram_user": true,
	"delete_scram_user": true,
	"sync_scram_users":  true,
	// Topic 权限管理
	"assign_topic_permission":       true,
	"revoke_topic_permission":       true,
	"batch_assign_topic_permission": true,
	// 审计日志
	"export_logs": true,
	"clean_logs":  true,
	// 监控
	"view_metrics": true,
	// 工单
	"submit_ticket":          true,
	"approve_ticket":         true,
	"reject_ticket":          true,
	"cancel_ticket":          true,
	"retry_ticket":           true,
	"view_ticket_credential": true,
}

// ValidResourceTypes 有效的资源类型
var ValidResourceTypes = map[string]bool{
	"user":             true,
	"cluster":          true,
	"topic":            true,
	"acl":              true,
	"scram_user":       true,
	"system":           true,
	"auth":             true,
	"monitor":          true,
	"audit_log":        true,
	"topic_permission": true,
	"ticket":           true,
	"inspection":       true,
	"consumer_group":   true,
	"host_mapping":     true,
}

// ValidStatuses 有效的状态
var ValidStatuses = map[string]bool{
	"success": true,
	"failed":  true,
}

// LogRequest 审计日志请求
type LogRequest struct {
	UserID       int64       `json:"user_id"`
	Username     string      `json:"username"`
	Action       string      `json:"action"`
	ResourceType string      `json:"resource_type"`
	ResourceID   string      `json:"resource_id"`
	ClusterID    *int64      `json:"cluster_id,omitempty"`
	Details      interface{} `json:"details,omitempty"`
	IPAddress    string      `json:"ip_address"`
	UserAgent    string      `json:"user_agent"`
	Status       string      `json:"status"`
}

// Service 审计服务
type Service struct {
	auditLogRepo repository.AuditLogRepository

	// 兜底落盘（2026-12-21 审计增强）：channel 满/DB 写失败时写本地 JSONL，
	// 周期回放补录入库，替代原「直接丢弃」策略，保证审计不丢。
	fallbackPath string
	fallbackMu   sync.Mutex
}

// NewService 创建审计服务
func NewService(auditLogRepo repository.AuditLogRepository) *Service {
	return &Service{
		auditLogRepo: auditLogRepo,
	}
}

// Log 记录审计日志（支持 context.Context 和 LogRequest）
func (s *Service) Log(ctx context.Context, req *LogRequest) error {
	// 验证字段完整性
	if err := s.validateAuditLogFields(req.UserID, req.Username, req.Action, req.ResourceType, req.Status); err != nil {
		return err
	}

	// 将 details 转换为 JSON 字符串并入库；DB 失败时兜底落盘（丢失点 2）
	if err := s.auditLogRepo.Create(ctx, s.buildAuditLog(req)); err != nil {
		if fbErr := s.WriteFallback(req); fbErr != nil && !errors.Is(fbErr, ErrFallbackDisabled) {
			log.Printf("[Audit] DB write failed AND fallback write failed: db=%v fallback=%v action=%s", err, fbErr, req.Action)
		}
		return err
	}
	return nil
}

// buildAuditLog 由 LogRequest 构建入库模型（Log 与回放共用）
func (s *Service) buildAuditLog(req *LogRequest) *models.AuditLog {
	var detailsStr string
	if req.Details != nil {
		if b, err := json.Marshal(req.Details); err == nil {
			detailsStr = string(b)
		}
	}
	return &models.AuditLog{
		UserID:     req.UserID,
		Username:   req.Username,
		Action:     req.Action,
		Resource:   req.ResourceType,
		ResourceID: req.ResourceID,
		ClusterID:  req.ClusterID,
		Details:    detailsStr,
		IPAddress:  req.IPAddress,
		UserAgent:  req.UserAgent,
		Status:     models.AuditStatus(req.Status),
	}
}

// EnableFallback 启用兜底落盘（path 为空则不启用，保持旧行为）
func (s *Service) EnableFallback(path string) {
	if path == "" {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		log.Printf("[Audit] Failed to create fallback dir, fallback disabled: %v", err)
		return
	}
	s.fallbackMu.Lock()
	s.fallbackPath = path
	s.fallbackMu.Unlock()
}

// WriteFallback 追加一条审计记录到兜底 JSONL 文件（channel 满/DB 失败时调用）
func (s *Service) WriteFallback(req *LogRequest) error {
	s.fallbackMu.Lock()
	defer s.fallbackMu.Unlock()
	if s.fallbackPath == "" {
		return ErrFallbackDisabled
	}
	line, err := json.Marshal(req)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(s.fallbackPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(append(line, '\n')); err != nil {
		return err
	}
	return nil
}

// ReplayFallback 回放兜底文件补录入库；全部成功则删除文件，部分失败则保留失败行。
// 返回成功补录条数。与 WriteFallback 互斥，回放期间的新兜底写入不会丢。
func (s *Service) ReplayFallback(ctx context.Context) (int, error) {
	s.fallbackMu.Lock()
	defer s.fallbackMu.Unlock()
	if s.fallbackPath == "" {
		return 0, nil
	}
	data, err := os.ReadFile(s.fallbackPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	inserted := 0
	var failed []string
	for _, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var req LogRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			// 畸形行保留待人工处理，不静默丢弃
			failed = append(failed, line)
			continue
		}
		if err := s.auditLogRepo.Create(ctx, s.buildAuditLog(&req)); err != nil {
			failed = append(failed, line)
			continue
		}
		inserted++
	}
	if len(failed) == 0 {
		if err := os.Remove(s.fallbackPath); err != nil && !os.IsNotExist(err) {
			return inserted, err
		}
	} else {
		if err := os.WriteFile(s.fallbackPath, []byte(strings.Join(failed, "\n")+"\n"), 0600); err != nil {
			return inserted, err
		}
	}
	return inserted, nil
}

// StartFallbackReplay 启动周期回放（启动时立即回放一次，之后按间隔；ctx 取消即停）
func (s *Service) StartFallbackReplay(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	go func() {
		if n, err := s.ReplayFallback(ctx); err != nil {
			log.Printf("[Audit] Fallback replay failed: %v", err)
		} else if n > 0 {
			log.Printf("[Audit] Fallback replayed %d records on startup", n)
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if n, err := s.ReplayFallback(ctx); err != nil {
					log.Printf("[Audit] Fallback replay failed: %v", err)
				} else if n > 0 {
					log.Printf("[Audit] Fallback replayed %d records", n)
				}
			}
		}
	}()
}

// GetFilters 筛选选项动态数据源：实际存在的操作类型/资源类型（2026-12-21）
func (s *Service) GetFilters(ctx context.Context) (actions, resources []string, err error) {
	actions, err = s.auditLogRepo.DistinctActions(ctx)
	if err != nil {
		return nil, nil, err
	}
	resources, err = s.auditLogRepo.DistinctResources(ctx)
	if err != nil {
		return nil, nil, err
	}
	return actions, resources, nil
}

// LogGin 记录审计日志（使用 gin.Context）
func (s *Service) LogGin(ctx *gin.Context, operation string, resourceType string, resourceID string, details string) error {
	// 验证字段完整性
	if err := s.validateAuditLogFields(0, "", operation, resourceType, "success"); err != nil {
		return err
	}

	userID := int64(0)
	username := ""

	if ctx != nil {
		if v, exists := ctx.Get("user_id"); exists {
			userID = v.(int64)
		}
		if v, exists := ctx.Get("username"); exists {
			username = v.(string)
		}
	}

	auditLog := &models.AuditLog{
		UserID:     userID,
		Username:   username,
		Action:     operation,
		Resource:   resourceType,
		ResourceID: resourceID,
		Details:    details,
		IPAddress:  getClientIP(ctx),
		UserAgent:  getUserAgent(ctx),
		Status:     models.AuditStatusSuccess,
	}

	return s.auditLogRepo.Create(ctx.Request.Context(), auditLog)
}

// LogError 记录错误操作的审计日志
func (s *Service) LogError(ctx *gin.Context, operation string, resourceType string, resourceID string, details string, err error) error {
	// 验证字段完整性
	if err := s.validateAuditLogFields(0, "", operation, resourceType, "failed"); err != nil {
		return err
	}

	userID := int64(0)
	username := ""

	if ctx != nil {
		if v, exists := ctx.Get("user_id"); exists {
			userID = v.(int64)
		}
		if v, exists := ctx.Get("username"); exists {
			username = v.(string)
		}
	}

	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}

	auditLog := &models.AuditLog{
		UserID:     userID,
		Username:   username,
		Action:     operation,
		Resource:   resourceType,
		ResourceID: resourceID,
		Details:    details,
		IPAddress:  getClientIP(ctx),
		UserAgent:  getUserAgent(ctx),
		Status:     models.AuditStatusFailed,
		ErrorMsg:   errMsg,
	}

	return s.auditLogRepo.Create(ctx.Request.Context(), auditLog)
}

// LogWithDetails 记录带完整详情的审计日志
func (s *Service) LogWithDetails(userID int64, username, operation, resourceType, resourceID, details, ipAddress, userAgent, status string, clusterID *int64) error {
	// 验证字段完整性
	if err := s.validateAuditLogFields(userID, username, operation, resourceType, status); err != nil {
		return err
	}

	auditLog := &models.AuditLog{
		UserID:     userID,
		Username:   username,
		Action:     operation,
		Resource:   resourceType,
		ResourceID: resourceID,
		ClusterID:  clusterID,
		Details:    details,
		IPAddress:  ipAddress,
		UserAgent:  userAgent,
		Status:     models.AuditStatus(status),
	}

	return s.auditLogRepo.Create(context.Background(), auditLog)
}

// validateAuditLogFields 验证审计日志字段完整性
func (s *Service) validateAuditLogFields(userID int64, username, action, resourceType, status string) error {
	// 验证操作类型（允许 HTTP 方法+路径格式或标准 action 格式）
	if action != "" && !ValidActions[action] {
		// 如果不是标准 action 格式，检查是否是 HTTP 方法+路径格式
		if !isHTTPMethodAction(action) {
			return fmt.Errorf("%w: %s", ErrInvalidAction, action)
		}
	}

	// 验证资源类型
	if resourceType != "" && !ValidResourceTypes[resourceType] {
		return fmt.Errorf("%w: %s", ErrInvalidResourceType, resourceType)
	}

	// 验证状态
	if status != "" && !ValidStatuses[status] {
		return fmt.Errorf("%w: %s", ErrInvalidStatus, status)
	}

	return nil
}

// isHTTPMethodAction 检查是否是 HTTP 方法+路径格式
func isHTTPMethodAction(action string) bool {
	methods := []string{"GET ", "POST ", "PUT ", "DELETE ", "PATCH "}
	for _, method := range methods {
		if len(action) > len(method) && action[:len(method)] == method {
			return true
		}
	}
	return false
}

// QueryLogs 查询审计日志
func (s *Service) QueryLogs(ctx context.Context, userID *int64, username, operation, resourceType, status *string, startTime, endTime *time.Time, page, pageSize int) ([]models.AuditLog, int64, error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}

	offset := (page - 1) * pageSize

	return s.auditLogRepo.Query(ctx, userID, username, operation, resourceType, status, startTime, endTime, pageSize, offset)
}

// CleanExpiredLogs 清理过期日志（默认180天）
func (s *Service) CleanExpiredLogs(ctx context.Context, days int) (int64, error) {
	if days <= 0 {
		days = 180
	}

	cutoffTime := time.Now().AddDate(0, 0, -days)
	return s.auditLogRepo.DeleteBefore(ctx, cutoffTime)
}

// GetAuditLog 获取单条审计日志
func (s *Service) GetAuditLog(ctx context.Context, logID int64) (*models.AuditLog, error) {
	return s.auditLogRepo.FindByID(ctx, logID)
}

// getClientIP 获取客户端IP
func getClientIP(ctx *gin.Context) string {
	if ctx == nil {
		return ""
	}

	// 优先从 X-Forwarded-For 获取
	if ip := ctx.GetHeader("X-Forwarded-For"); ip != "" {
		return ip
	}
	// 然后从 X-Real-IP 获取
	if ip := ctx.GetHeader("X-Real-IP"); ip != "" {
		return ip
	}
	// 最后从 RemoteAddr 获取
	return ctx.ClientIP()
}

// getUserAgent 获取用户代理
func getUserAgent(ctx *gin.Context) string {
	if ctx == nil {
		return ""
	}
	return ctx.GetHeader("User-Agent")
}

// Handler HTTP 处理器
type Handler struct {
	svc *Service
}

// NewHandler 创建审计处理器
func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

// ListAuditLogs 处理获取审计日志列表请求
func (h *Handler) ListAuditLogs(c *gin.Context) {
	// 解析查询参数
	var userID *int64
	if userIDStr := c.Query("user_id"); userIDStr != "" {
		id, err := fmt.Sscanf(userIDStr, "%d", &userID)
		if err != nil || id == 0 {
			userID = nil
		}
	}

	username := c.Query("username")
	operation := c.Query("operation")
	resourceType := c.Query("resource_type")
	status := c.Query("status")

	var startTime, endTime *time.Time
	if startStr := c.Query("start_time"); startStr != "" {
		if t, err := time.Parse(time.RFC3339, startStr); err == nil {
			startTime = &t
		}
	}
	if endStr := c.Query("end_time"); endStr != "" {
		if t, err := time.Parse(time.RFC3339, endStr); err == nil {
			endTime = &t
		}
	}

	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))

	logs, total, err := h.svc.QueryLogs(
		c.Request.Context(),
		userID,
		&username,
		&operation,
		&resourceType,
		&status,
		startTime,
		endTime,
		page,
		pageSize,
	)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, gin.H{
		"data":  logs,
		"total": total,
		"page":  page,
		"size":  pageSize,
	})
}

// GetFilters 处理筛选选项请求（动态返回实际存在的操作/资源类型）
func (h *Handler) GetFilters(c *gin.Context) {
	actions, resources, err := h.svc.GetFilters(c.Request.Context())
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}
	c.JSON(200, gin.H{"actions": actions, "resources": resources})
}

// CleanLogs 处理清理过期日志请求
func (h *Handler) CleanLogs(c *gin.Context) {
	days, _ := strconv.Atoi(c.DefaultQuery("days", "180"))

	deleted, err := h.svc.CleanExpiredLogs(c.Request.Context(), days)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	c.JSON(200, gin.H{
		"message":       "logs cleaned successfully",
		"deleted_count": deleted,
	})
}

// ExportLogs 处理导出审计日志请求（CSV 格式）
func (h *Handler) ExportLogs(c *gin.Context) {
	// 解析查询参数（与 ListAuditLogs 相同）
	var userID *int64
	if userIDStr := c.Query("user_id"); userIDStr != "" {
		id, err := fmt.Sscanf(userIDStr, "%d", &userID)
		if err != nil || id == 0 {
			userID = nil
		}
	}

	username := c.Query("username")
	operation := c.Query("operation")
	resourceType := c.Query("resource_type")
	status := c.Query("status")

	var startTime, endTime *time.Time
	if startStr := c.Query("start_time"); startStr != "" {
		if t, err := time.Parse(time.RFC3339, startStr); err == nil {
			startTime = &t
		}
	}
	if endStr := c.Query("end_time"); endStr != "" {
		if t, err := time.Parse(time.RFC3339, endStr); err == nil {
			endTime = &t
		}
	}

	// 导出最多 10000 条
	pageSize := 10000
	logs, _, err := h.svc.QueryLogs(
		c.Request.Context(),
		userID,
		&username,
		&operation,
		&resourceType,
		&status,
		startTime,
		endTime,
		1,
		pageSize,
	)
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()})
		return
	}

	// 设置 CSV 响应头
	c.Header("Content-Type", "text/csv; charset=utf-8")
	c.Header("Content-Disposition", "attachment; filename=audit_logs.csv")

	// 写入 BOM（解决 Excel 中文乱码）
	c.Writer.Write([]byte{0xEF, 0xBB, 0xBF})

	writer := csv.NewWriter(c.Writer)
	defer writer.Flush()

	// 写入表头
	writer.Write([]string{
		"ID", "用户ID", "用户名", "操作", "资源类型", "资源ID",
		"集群ID", "详情", "IP地址", "User-Agent", "状态", "错误信息", "创建时间",
	})

	// 写入数据
	for _, log := range logs {
		clusterID := ""
		if log.ClusterID != nil {
			clusterID = strconv.FormatInt(*log.ClusterID, 10)
		}
		writer.Write([]string{
			strconv.FormatInt(log.LogID, 10),
			strconv.FormatInt(log.UserID, 10),
			log.Username,
			log.Action,
			log.Resource,
			log.ResourceID,
			clusterID,
			log.Details,
			log.IPAddress,
			log.UserAgent,
			string(log.Status),
			log.ErrorMsg,
			log.CreatedAt.Format(time.RFC3339),
		})
	}
}

// GetAuditLogDetail 处理获取单条审计日志详情请求
func (h *Handler) GetAuditLogDetail(c *gin.Context) {
	idStr := c.Param("id")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		c.JSON(400, gin.H{"error": "invalid id"})
		return
	}

	log, err := h.svc.GetAuditLog(c.Request.Context(), id)
	if err != nil {
		c.JSON(404, gin.H{"error": "audit log not found"})
		return
	}

	c.JSON(200, gin.H{"data": log})
}
