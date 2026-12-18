package inspection

// handler.go —— 巡检 HTTP 接口
//
// 权限口径：读接口（列表/详情/明细/导出）对已认证用户开放（健康结论不含消息内容等敏感数据）；
// 手动触发仅超级管理员（路由层 RequireSuperAdmin）。

import (
	"fmt"
	"net/http"
	"strconv"
	"time"

	"kafka-management-platform/internal/middleware"

	"github.com/gin-gonic/gin"
)

// Handler 巡检处理器
type Handler struct {
	svc *Service
}

// NewHandler 创建巡检处理器
func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

// List 报告分页列表 GET /inspections?page=&page_size=&type=
func (h *Handler) List(c *gin.Context) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}
	reportType := c.Query("type")

	ctx, cancel := contextWithTimeout(c, 15*time.Second)
	defer cancel()
	reports, total, err := h.svc.ListReports(ctx, reportType, (page-1)*pageSize, pageSize)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"reports":  reports,
		"total":    total,
		"page":     page,
		"pageSize": pageSize,
		"running":  h.svc.IsRunning(),
	})
}

// Detail 报告详情（含集群结果）GET /inspections/:id
func (h *Handler) Detail(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid report id"})
		return
	}
	ctx, cancel := contextWithTimeout(c, 15*time.Second)
	defer cancel()
	report, clusters, err := h.svc.GetReportDetail(ctx, id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "report not found"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"report": report, "clusters": clusters})
}

// ClusterItems 单集群巡检项明细 GET /inspections/:id/clusters/:clusterId
func (h *Handler) ClusterItems(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid report id"})
		return
	}
	clusterID, err := strconv.ParseInt(c.Param("clusterId"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cluster id"})
		return
	}
	ctx, cancel := contextWithTimeout(c, 15*time.Second)
	defer cancel()
	items, err := h.svc.GetClusterItems(ctx, id, clusterID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items})
}

// Export 报告文本导出 GET /inspections/:id/export
func (h *Handler) Export(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid report id"})
		return
	}
	ctx, cancel := contextWithTimeout(c, 30*time.Second)
	defer cancel()
	text, err := h.svc.ExportText(ctx, id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "report not found"})
		return
	}
	filename := fmt.Sprintf("kafka-inspection-%d.txt", id)
	c.Header("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filename))
	c.Data(http.StatusOK, "text/plain; charset=utf-8", []byte(text))
}

// Trigger 手动触发巡检 POST /inspections {"report_type":"quick|deep"}（仅超管）
func (h *Handler) Trigger(c *gin.Context) {
	var req struct {
		ReportType string `json:"report_type" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "report_type is required (quick|deep)"})
		return
	}
	username := middleware.GetUsername(c)
	if username == "" {
		username = "unknown"
	}
	id, err := h.svc.Trigger(req.ReportType, username)
	if err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusAccepted, gin.H{"report_id": id, "status": "running"})
}
