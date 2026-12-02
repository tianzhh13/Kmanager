package handler

import (
	"net/http"
	"strconv"

	"kafka-management-platform/internal/middleware"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/service/consumergroup"

	"github.com/gin-gonic/gin"
)

// ConsumerGroupHandler 消费组管理处理器
type ConsumerGroupHandler struct {
	cgSvc *consumergroup.Service
}

// NewConsumerGroupHandler 创建消费组管理处理器
func NewConsumerGroupHandler(cgSvc *consumergroup.Service) *ConsumerGroupHandler {
	return &ConsumerGroupHandler{cgSvc: cgSvc}
}

func parseBoolQuery(c *gin.Context, name string, def bool) bool {
	v := c.Query(name)
	if v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

// ListConsumerGroups 获取集群所有消费组（实时状态 + 活动时间线）
// GET /api/v1/consumer-groups?cluster_id=1&include_internal=false
func (h *ConsumerGroupHandler) ListConsumerGroups(c *gin.Context) {
	clusterID, err := strconv.ParseInt(c.Query("cluster_id"), 10, 64)
	if err != nil || clusterID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cluster_id"})
		return
	}
	includeInternal := parseBoolQuery(c, "include_internal", false)

	groups, err := h.cgSvc.ListConsumerGroups(c.Request.Context(), clusterID, includeInternal)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": groups})
}

// GetConsumerGroup 获取单个消费组详情（成员/分配/时间线）
// GET /api/v1/consumer-groups/:groupId?cluster_id=1
func (h *ConsumerGroupHandler) GetConsumerGroup(c *gin.Context) {
	clusterID, err := strconv.ParseInt(c.Query("cluster_id"), 10, 64)
	if err != nil || clusterID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cluster_id"})
		return
	}
	groupID := c.Param("groupId")
	if groupID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "group id is required"})
		return
	}

	detail, err := h.cgSvc.GetConsumerGroupDetail(c.Request.Context(), clusterID, groupID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, detail)
}

// GetGroupTimeline 获取组状态机时间线（事件列表）
// GET /api/v1/consumer-groups/:groupId/timeline?cluster_id=1&days=7
func (h *ConsumerGroupHandler) GetGroupTimeline(c *gin.Context) {
	clusterID, err := strconv.ParseInt(c.Query("cluster_id"), 10, 64)
	if err != nil || clusterID <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cluster_id"})
		return
	}
	groupID := c.Param("groupId")
	days, _ := strconv.Atoi(c.DefaultQuery("days", "7"))

	timeline, err := h.cgSvc.GetGroupTimeline(c.Request.Context(), clusterID, groupID, days)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, timeline)
}

// ListStaleGroups 列出僵尸组候选（Empty 且长期无提交）
// GET /api/v1/consumer-groups/stale?cluster_id=1&days=7
// 不带 cluster_id 时返回全部集群，仅管理员可见（避免普通用户看到无权限集群的组）
func (h *ConsumerGroupHandler) ListStaleGroups(c *gin.Context) {
	var clusterID int64
	if v := c.Query("cluster_id"); v != "" {
		id, err := strconv.ParseInt(v, 10, 64)
		if err != nil || id < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid cluster_id"})
			return
		}
		clusterID = id
	} else {
		role := middleware.GetUserRole(c)
		if role != string(models.RoleSuperAdmin) && role != string(models.RoleClusterAdmin) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "cluster_id is required"})
			return
		}
	}
	days, _ := strconv.Atoi(c.DefaultQuery("days", "7"))

	result, err := h.cgSvc.ListStaleGroups(c.Request.Context(), clusterID, days)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, result)
}

// DeleteConsumerGroupRequest 删除消费组请求
type DeleteConsumerGroupRequest struct {
	ClusterID int64 `json:"cluster_id" binding:"required"`
}

// DeleteConsumerGroup 清理消费组（仅 Empty 组，先删 offset 再删组）
// DELETE /api/v1/consumer-groups/:groupId
func (h *ConsumerGroupHandler) DeleteConsumerGroup(c *gin.Context) {
	groupID := c.Param("groupId")

	var req DeleteConsumerGroupRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request parameters"})
		return
	}

	// 安全校验：仅 Empty 状态组可删除（service 内实现）
	if err := h.cgSvc.DeleteConsumerGroup(c.Request.Context(), req.ClusterID, groupID, false); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"message": "consumer group deleted"})
}
