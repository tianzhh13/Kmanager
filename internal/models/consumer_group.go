package models

import "time"

// ConsumerGroupState 消费组状态（对应 Kafka 组状态机，KIP-848 之前）。
// 用于前端状态机可视化与告警判断。
const (
	GroupStateUnknown            = "Unknown"
	GroupStatePreparingRebalance = "PreparingRebalance"
	GroupStateCompletingRebalance = "CompletingRebalance"
	GroupStateStable             = "Stable"
	GroupStateEmpty              = "Empty"
	GroupStateDead               = "Dead"
	// KIP-848 引入的新状态（部分新版本集群可能出现）
	GroupStateAssigning   = "Assigning"
	GroupStateReconciling = "Reconciling"
)

// ConsumerGroupEventType 消费组事件类型
const (
	GroupEventStateChange  = "state_change"  // 状态迁移
	GroupEventRebalance    = "rebalance"     // 观测到重平衡（进入 preparing/completing 或成员变更）
	GroupEventMemberChange = "member_change" // 成员变化
	GroupEventGroupCreated = "group_created" // 首次观测到该组
	GroupEventGroupDeleted = "group_deleted" // 该组被清理（删除 offsets）
)

// ConsumerGroupActivity 消费组活动记录。
// 由采集器（collector）每轮与 Kafka 对账后增量维护：
//   - last_offset_update_at：最近一次观测到已提交 offset 推进的时间（采集粒度 30s，近似“最后提交时间”）
//   - last_seen_at：最近一次在该集群观测到该组的时间（最后采集时间 / 组是否还存在于集群）
//   - rebalance_count / last_rebalance_at：累计观测到的重平衡次数与最近一次时间
//
// 用于识别僵尸组（Empty 且长期无提交）、重平衡风暴（短时间重平衡次数高）、以及给清理提供依据。
type ConsumerGroupActivity struct {
	ID                 int64      `gorm:"column:id;primaryKey;autoIncrement" json:"id"`
	ClusterID          int64      `gorm:"column:cluster_id;not null;uniqueIndex:uk_cluster_group" json:"cluster_id"`
	GroupID            string     `gorm:"column:group_id;type:varchar(255);not null;uniqueIndex:uk_cluster_group" json:"group_id"`
	State              string     `gorm:"column:state;type:varchar(64);not null;default:''" json:"state"`
	MemberCount        int        `gorm:"column:member_count;not null;default:0" json:"member_count"`
	StaticMemberCount  int        `gorm:"column:static_member_count;not null;default:0" json:"static_member_count"`
	ProtocolType       string     `gorm:"column:protocol_type;type:varchar(64);not null;default:''" json:"protocol_type"`
	FirstSeenAt        time.Time  `gorm:"column:first_seen_at" json:"first_seen_at"`                      // 首次观测（采集）到该组
	LastSeenAt         time.Time  `gorm:"column:last_seen_at" json:"last_seen_at"`                        // 最后观测到该组
	LastOffsetUpdateAt *time.Time `gorm:"column:last_offset_update_at" json:"last_offset_update_at"`      // 最后提交偏移推进时间
	LastStateChangeAt  *time.Time `gorm:"column:last_state_change_at" json:"last_state_change_at"`        // 最后状态变更时间
	LastRebalanceAt    *time.Time `gorm:"column:last_rebalance_at" json:"last_rebalance_at"`              // 最后重平衡时间
	RebalanceCount     int64      `gorm:"column:rebalance_count;not null;default:0" json:"rebalance_count"` // 累计观测到的重平衡次数
	LastMemberSignature   string     `gorm:"column:last_member_signature;type:text" json:"-"`                // 上次成员(member_id)签名，检测成员变更
	OffsetFingerprint  string     `gorm:"column:offset_fingerprint;type:text" json:"-"`                   // 上次提交 offset 指纹，检测提交推进
}

// ConsumerGroupEvent 消费组事件（状态迁移 / 重平衡 / 成员变更 / 创建删除）。
// 采集器每轮检测到变化时追加，构成组的状态机时间线，用于可视化与重平衡频率统计。
type ConsumerGroupEvent struct {
	ID          int64     `gorm:"column:id;primaryKey;autoIncrement" json:"id"`
	ClusterID   int64     `gorm:"column:cluster_id;not null;index:idx_cg_group_time,priority:1" json:"cluster_id"`
	GroupID     string    `gorm:"column:group_id;type:varchar(255);not null;index:idx_cg_group_time,priority:2" json:"group_id"`
	EventType   string    `gorm:"column:event_type;type:varchar(32);not null" json:"event_type"`
	FromState   string    `gorm:"column:from_state;type:varchar(64);not null;default:''" json:"from_state"`
	ToState     string    `gorm:"column:to_state;type:varchar(64);not null;default:''" json:"to_state"`
	MemberCount int       `gorm:"column:member_count;not null;default:0" json:"member_count"`
	Detail      string    `gorm:"column:detail;type:varchar(512);not null;default:''" json:"detail"`
	CreatedAt   time.Time `gorm:"column:created_at;index:idx_cg_group_time,priority:3" json:"created_at"`
}