package collector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/service/monitor"
	"kafka-management-platform/pkg/kafka"
	"kafka-management-platform/pkg/victoriametrics"
)

// topicConsumerGroupDescriptions 消费组描述获取分发（Task 11.1）：
// adminClient 非 nil 走池化共享连接，否则独立建连回退。
func (c *Collector) topicConsumerGroupDescriptions(ctx context.Context, clusterID int64, groupIDs []string, adminClient *kafka.AdminClient) (map[string]*monitor.ConsumerGroupDescription, error) {
	if adminClient != nil {
		return c.monitorSvc.GetConsumerGroupDescriptionsWithAdmin(ctx, adminClient, groupIDs)
	}
	return c.monitorSvc.GetConsumerGroupDescriptions(ctx, clusterID, groupIDs)
}

// 消费组事件表保留时长（超期自动清理）
const consumerGroupEventRetention = 30 * 24 * time.Hour

// collectConsumerGroupActivity 采集消费组活动（状态机/提交时间/重平衡事件）并写入数据库。
// 每轮与上一轮活动表对比生成事件（状态迁移/重平衡/成员变更/创建/删除），
// 返回写入 VM 的消费组状态指标。adminClient 非 nil 时复用池化连接（Task 11.1）。
func (c *Collector) collectConsumerGroupActivity(ctx context.Context, cluster *models.Cluster, groups []*monitor.ConsumerGroupInfo, adminClient *kafka.AdminClient) ([]victoriametrics.Metric, error) {
	// 1. 过滤内部组，取完整描述（状态/成员/协议）
	now := time.Now()
	groupIDs := make([]string, 0, len(groups))
	for _, g := range groups {
		if strings.HasPrefix(g.GroupID, "__") {
			continue
		}
		groupIDs = append(groupIDs, g.GroupID)
	}
	sort.Strings(groupIDs)

	describeStart := time.Now()
	logger.Debug("Collector stage started", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "consumer_group_descriptions", "groups", len(groupIDs))
	descByGroup, err := c.topicConsumerGroupDescriptions(ctx, cluster.ClusterID, groupIDs, adminClient)
	logger.Debug("Collector stage completed", "component", "collector", "cluster_id", cluster.ClusterID, "stage", "consumer_group_descriptions", "elapsed", time.Since(describeStart), "groups", len(descByGroup), "error", err)
	if err != nil {
		return nil, fmt.Errorf("failed to describe consumer groups: %w", err)
	}

	// 2. 上一轮活动表
	prevActivities, err := c.consumerGroupRepo.ListByCluster(ctx, cluster.ClusterID)
	if err != nil {
		logger.Warn("Failed to load previous consumer group activities", "cluster_id", cluster.ClusterID, "error", err)
		prevActivities = nil
	}
	prevByGroup := make(map[string]*models.ConsumerGroupActivity, len(prevActivities))
	for _, a := range prevActivities {
		prevByGroup[a.GroupID] = a
	}

	// 3. 逐组对比并 upsert 活动 + 生成事件
	var vmMetrics []victoriametrics.Metric
	baseLabels := map[string]string{
		"cluster_id":   strconv.FormatInt(cluster.ClusterID, 10),
		"cluster_name": cluster.ClusterName,
	}

	for _, g := range groups {
		if strings.HasPrefix(g.GroupID, "__") {
			continue
		}

		desc := descByGroup[g.GroupID]
		state := ""
		protocolType := ""
		memberSig := ""
		staticCount := 0
		memberCount := g.Members
		if desc != nil {
			state = desc.State
			protocolType = desc.ProtocolType
			memberSig = memberSignature(desc)
			for _, m := range desc.Members {
				if m.IsStatic {
					staticCount++
				}
			}
		}

		// 提交 offset 指纹（检测提交推进）
		offsetSig := offsetFingerprint(g)

		activity := &models.ConsumerGroupActivity{
			ClusterID:           cluster.ClusterID,
			GroupID:             g.GroupID,
			State:               state,
			MemberCount:         memberCount,
			StaticMemberCount:   staticCount,
			ProtocolType:        protocolType,
			FirstSeenAt:         now,
			LastSeenAt:          now,
			LastMemberSignature: memberSig,
			OffsetFingerprint:   offsetSig,
		}

		prev := prevByGroup[g.GroupID]
		delete(prevByGroup, g.GroupID) // 剩下的即本轮消失的组

		if prev != nil {
			activity.FirstSeenAt = prev.FirstSeenAt
			activity.RebalanceCount = prev.RebalanceCount

			// 提交推进检测：指纹变化视为有新提交
			if offsetSig != prev.OffsetFingerprint {
				activity.LastOffsetUpdateAt = &now
			} else {
				activity.LastOffsetUpdateAt = prev.LastOffsetUpdateAt
			}

			// 状态迁移检测
			if state != prev.State {
				activity.LastStateChangeAt = &now
				if isRebalanceTransition(prev.State, state) {
					activity.RebalanceCount = prev.RebalanceCount + 1
					activity.LastRebalanceAt = &now
					c.createEventQuietly(ctx, cluster.ClusterID, g.GroupID, models.GroupEventRebalance, prev.State, state, memberCount, "state transition")
				} else {
					activity.LastStateChangeAt = &now
					c.createEventQuietly(ctx, cluster.ClusterID, g.GroupID, models.GroupEventStateChange, prev.State, state, memberCount, "")
				}
			} else {
				activity.LastStateChangeAt = prev.LastStateChangeAt
				activity.LastRebalanceAt = prev.LastRebalanceAt

				// 同状态下成员集合变化（扩缩容）也视为一次重平衡
				if memberSig != prev.LastMemberSignature {
					activity.RebalanceCount = prev.RebalanceCount + 1
					activity.LastRebalanceAt = &now
					c.createEventQuietly(ctx, cluster.ClusterID, g.GroupID, models.GroupEventRebalance, prev.State, state, memberCount, "member change")
				}
			}
		} else {
			// 首次观测到该组
			activity.LastOffsetUpdateAt = &now
			c.createEventQuietly(ctx, cluster.ClusterID, g.GroupID, models.GroupEventGroupCreated, "", state, memberCount, "first seen")
		}

		if err := c.consumerGroupRepo.UpsertActivity(ctx, activity); err != nil {
			logger.Warn("Failed to upsert consumer group activity", "cluster_id", cluster.ClusterID, "group", g.GroupID, "error", err)
		}

		// 状态指标（VM，用于状态分布趋势与告警）
		cgLabels := copyLabels(baseLabels)
		cgLabels["consumergroup"] = g.GroupID
		cgLabels["state"] = state
		vmMetrics = append(vmMetrics,
			victoriametrics.Metric{Name: "kafka_consumergroup_state", Value: 1, Labels: cgLabels},
			victoriametrics.Metric{Name: "kafka_consumergroup_static_members", Value: float64(staticCount), Labels: copyLabels(cgLabels)},
		)
	}

	// 4. 本轮消失的组：记录删除事件并清理活动记录
	for groupID, prev := range prevByGroup {
		c.createEventQuietly(ctx, cluster.ClusterID, groupID, models.GroupEventGroupDeleted, prev.State, "", 0, "group disappeared from cluster")
		if err := c.consumerGroupRepo.DeleteByGroup(ctx, cluster.ClusterID, groupID); err != nil {
			logger.Warn("Failed to delete consumer group activity", "cluster_id", cluster.ClusterID, "group", groupID, "error", err)
		}
	}

	// 5. 定期清理过期事件（单条 DELETE，代价可接受）
	if n, err := c.consumerGroupRepo.PurgeEventsBefore(ctx, now.Add(-consumerGroupEventRetention)); err == nil && n > 0 {
		logger.Info("Purged consumer group events", "count", n)
	}

	return vmMetrics, nil
}

// isRebalanceTransition 判断状态迁移是否属于重平衡过程
func isRebalanceTransition(from, to string) bool {
	rebalanceStates := map[string]bool{
		models.GroupStatePreparingRebalance:  true,
		models.GroupStateCompletingRebalance: true,
	}
	// 进入重平衡中间态，或从中间态回到 Stable
	return rebalanceStates[to] || (rebalanceStates[from] && to == models.GroupStateStable)
}

// memberSignature 构建成员签名（member_id 集合，用于成员变更检测）
func memberSignature(desc *monitor.ConsumerGroupDescription) string {
	ids := make([]string, 0, len(desc.Members))
	for _, m := range desc.Members {
		ids = append(ids, m.MemberID)
	}
	sort.Strings(ids)
	return strings.Join(ids, ",")
}

// offsetFingerprint 构建组提交 offset 指纹（topic:partition:offset 拼接后哈希）
func offsetFingerprint(g *monitor.ConsumerGroupInfo) string {
	var parts []string
	for _, t := range g.Topics {
		for _, p := range t.Partitions {
			parts = append(parts, fmt.Sprintf("%s:%d:%d", t.Topic, p.Partition, p.CurrentOffset))
		}
	}
	sort.Strings(parts)
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(sum[:])
}

// createEventQuietly 写事件（失败仅记日志，不阻断采集）
func (c *Collector) createEventQuietly(ctx context.Context, clusterID int64, groupID, eventType, fromState, toState string, memberCount int, detail string) {
	event := &models.ConsumerGroupEvent{
		ClusterID:   clusterID,
		GroupID:     groupID,
		EventType:   eventType,
		FromState:   fromState,
		ToState:     toState,
		MemberCount: memberCount,
		Detail:      detail,
		CreatedAt:   time.Now(),
	}
	if err := c.consumerGroupRepo.CreateEvent(ctx, event); err != nil {
		logger.Warn("Failed to create consumer group event", "cluster_id", clusterID, "group", groupID, "error", err)
	}
}
