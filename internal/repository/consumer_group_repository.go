package repository

import (
	"context"
	"time"

	"kafka-management-platform/internal/models"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ConsumerGroupRepository 消费组活动/事件数据访问接口
type ConsumerGroupRepository interface {
	UpsertActivity(ctx context.Context, activity *models.ConsumerGroupActivity) error
	FindByGroup(ctx context.Context, clusterID int64, groupID string) (*models.ConsumerGroupActivity, error)
	ListByCluster(ctx context.Context, clusterID int64) ([]*models.ConsumerGroupActivity, error)
	ListAll(ctx context.Context) ([]*models.ConsumerGroupActivity, error)
	ListStale(ctx context.Context, notActiveSince time.Time, states []string) ([]*models.ConsumerGroupActivity, error)
	DeleteByCluster(ctx context.Context, clusterID int64) error
	DeleteByGroup(ctx context.Context, clusterID int64, groupID string) error
	CreateEvent(ctx context.Context, event *models.ConsumerGroupEvent) error
	ListEvents(ctx context.Context, clusterID int64, groupID string, since time.Time, limit int) ([]*models.ConsumerGroupEvent, error)
	CountRebalanceEventsSince(ctx context.Context, clusterID int64, since time.Time) (map[string]int64, error)
	PurgeEventsBefore(ctx context.Context, before time.Time) (int64, error)
}

type consumerGroupRepository struct {
	db *gorm.DB
}

// NewConsumerGroupRepository 创建消费组活动仓库实例
func NewConsumerGroupRepository(db *gorm.DB) ConsumerGroupRepository {
	return &consumerGroupRepository{db: db}
}

func (r *consumerGroupRepository) UpsertActivity(ctx context.Context, activity *models.ConsumerGroupActivity) error {
	// OnConflict 时更新实时快照字段；first_seen_at 保持首次值
	return r.db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "cluster_id"}, {Name: "group_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"state", "member_count", "static_member_count", "protocol_type", "last_seen_at",
			"last_offset_update_at", "last_state_change_at", "last_rebalance_at", "rebalance_count",
			"last_member_signature", "offset_fingerprint",
		}),
	}).Create(activity).Error
}

func (r *consumerGroupRepository) FindByGroup(ctx context.Context, clusterID int64, groupID string) (*models.ConsumerGroupActivity, error) {
	var activity models.ConsumerGroupActivity
	err := r.db.WithContext(ctx).
		Where("cluster_id = ? AND group_id = ?", clusterID, groupID).
		First(&activity).Error
	if err != nil {
		return nil, err
	}
	return &activity, nil
}

func (r *consumerGroupRepository) ListByCluster(ctx context.Context, clusterID int64) ([]*models.ConsumerGroupActivity, error) {
	var list []*models.ConsumerGroupActivity
	err := r.db.WithContext(ctx).
		Where("cluster_id = ?", clusterID).
		Order("group_id").
		Find(&list).Error
	return list, err
}

func (r *consumerGroupRepository) ListAll(ctx context.Context) ([]*models.ConsumerGroupActivity, error) {
	var list []*models.ConsumerGroupActivity
	err := r.db.WithContext(ctx).Order("group_id").Find(&list).Error
	return list, err
}

// ListStale 查询僵尸组候选：状态在指定列表中（通常为 Empty）、且距最后提交活跃已超过 notActiveSince。
// 注意：使用 last_offset_update_at（提交活跃）而非 last_seen_at（采集器最后看到该组的时间，
// Empty 组也会被每轮刷新），否则无法识别僵尸组。
func (r *consumerGroupRepository) ListStale(ctx context.Context, notActiveSince time.Time, states []string) ([]*models.ConsumerGroupActivity, error) {
	query := r.db.WithContext(ctx).
		Where("COALESCE(last_offset_update_at, first_seen_at) < ?", notActiveSince)
	if len(states) > 0 {
		query = query.Where("state IN ?", states)
	}
	var list []*models.ConsumerGroupActivity
	err := query.Order("COALESCE(last_offset_update_at, first_seen_at)").Find(&list).Error
	return list, err
}

func (r *consumerGroupRepository) DeleteByCluster(ctx context.Context, clusterID int64) error {
	return r.db.WithContext(ctx).
		Where("cluster_id = ?", clusterID).
		Delete(&models.ConsumerGroupActivity{}).Error
}

func (r *consumerGroupRepository) DeleteByGroup(ctx context.Context, clusterID int64, groupID string) error {
	return r.db.WithContext(ctx).
		Where("cluster_id = ? AND group_id = ?", clusterID, groupID).
		Delete(&models.ConsumerGroupActivity{}).Error
}

func (r *consumerGroupRepository) CreateEvent(ctx context.Context, event *models.ConsumerGroupEvent) error {
	return r.db.WithContext(ctx).Create(event).Error
}

func (r *consumerGroupRepository) ListEvents(ctx context.Context, clusterID int64, groupID string, since time.Time, limit int) ([]*models.ConsumerGroupEvent, error) {
	if limit <= 0 || limit > 1000 {
		limit = 200
	}
	var list []*models.ConsumerGroupEvent
	err := r.db.WithContext(ctx).
		Where("cluster_id = ? AND group_id = ? AND created_at >= ?", clusterID, groupID, since).
		Order("created_at DESC").
		Limit(limit).
		Find(&list).Error
	return list, err
}

// PurgeEventsBefore 清理指定时间之前的事件，避免事件表无限增长
func (r *consumerGroupRepository) PurgeEventsBefore(ctx context.Context, before time.Time) (int64, error) {
	result := r.db.WithContext(ctx).
		Where("created_at < ?", before).
		Delete(&models.ConsumerGroupEvent{})
	return result.RowsAffected, result.Error
}

// CountRebalanceEventsSince 统计指定时间之后各组的重平衡事件数（SQL 聚合，避免全量拉取）
func (r *consumerGroupRepository) CountRebalanceEventsSince(ctx context.Context, clusterID int64, since time.Time) (map[string]int64, error) {
	var rows []struct {
		GroupID string
		Count   int64
	}
	err := r.db.WithContext(ctx).
		Model(&models.ConsumerGroupEvent{}).
		Select("group_id, COUNT(*) as count").
		Where("cluster_id = ? AND event_type = ? AND created_at >= ?", clusterID, models.GroupEventRebalance, since).
		Group("group_id").
		Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	result := make(map[string]int64, len(rows))
	for _, row := range rows {
		result[row.GroupID] = row.Count
	}
	return result, nil
}
