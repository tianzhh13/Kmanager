package models

import "time"

// 巡检报告类型
const (
	InspectionTypeQuick = "quick" // 每日快巡（17 项即时值）
	InspectionTypeDeep  = "deep"  // 每周深巡（含趋势类项）
)

// 巡检触发方式
const (
	InspectionTriggerScheduled = "scheduled"
	InspectionTriggerManual    = "manual"
)

// 巡检报告状态
const (
	InspectionStatusRunning   = "running"
	InspectionStatusCompleted = "completed"
	InspectionStatusFailed    = "failed"
)

// 巡检分级（与现行巡检口径固定模板一致）
const (
	InspectionGradeOK           = "OK"           // 健康（得分 ≥90）
	InspectionGradeWarn         = "WARN"         // 亚健康（75–89）
	InspectionGradeCrit         = "CRIT"         // 不健康（<75 或命中一票否决）
	InspectionGradeUngraded     = "UNGRADED"     // 数据覆盖率不足，不予分级
	InspectionGradeInsufficient = "INSUFFICIENT" // 报告级：全部集群数据不足
)

// 巡检项评估档位
const (
	InspectionLevelOK          = "OK"
	InspectionLevelWarn        = "WARN"
	InspectionLevelCrit        = "CRIT"
	InspectionLevelUnevaluated = "UNEVALUATED" // 缺数据：不计分、按已评估权重归一化
)

// InspectionReport 巡检报告（一次巡检批次）
type InspectionReport struct {
	ReportID      int64      `gorm:"column:report_id;primaryKey;autoIncrement" json:"report_id"`
	ReportType    string     `gorm:"column:report_type;type:varchar(16);not null;index:idx_insp_type" json:"report_type"`
	TriggerType   string     `gorm:"column:trigger_type;type:varchar(16);not null" json:"trigger_type"`
	Status        string     `gorm:"column:status;type:varchar(16);not null;index:idx_insp_status" json:"status"`
	Scope         string     `gorm:"column:scope;type:varchar(64);not null;default:ledger" json:"scope"` // 台账口径（平台注册 active 集群）
	ClusterCount  int        `gorm:"column:cluster_count;not null;default:0" json:"cluster_count"`
	OKCount       int        `gorm:"column:ok_count;not null;default:0" json:"ok_count"`
	WarnCount     int        `gorm:"column:warn_count;not null;default:0" json:"warn_count"`
	CritCount     int        `gorm:"column:crit_count;not null;default:0" json:"crit_count"`
	UngradedCount int        `gorm:"column:ungraded_count;not null;default:0" json:"ungraded_count"`
	OverallGrade  string     `gorm:"column:overall_grade;type:varchar(16)" json:"overall_grade"`
	ErrorMsg      string     `gorm:"column:error_msg;type:text" json:"error_msg"`
	CreatedBy     string     `gorm:"column:created_by;type:varchar(64)" json:"created_by"`
	StartedAt     time.Time  `gorm:"column:started_at;not null;index:idx_insp_started" json:"started_at"`
	FinishedAt    *time.Time `gorm:"column:finished_at" json:"finished_at"`
}

// TableName 指定表名
func (InspectionReport) TableName() string { return "inspection_report" }

// InspectionClusterResult 单集群巡检结果
type InspectionClusterResult struct {
	ID              int64     `gorm:"column:id;primaryKey;autoIncrement" json:"id"`
	ReportID        int64     `gorm:"column:report_id;not null;index:idx_insp_cr_report" json:"report_id"`
	ClusterID       int64     `gorm:"column:cluster_id;not null" json:"cluster_id"`
	ClusterName     string    `gorm:"column:cluster_name;type:varchar(128);not null" json:"cluster_name"`
	Score           float64   `gorm:"column:score;not null;default:0" json:"score"`                       // 归一化后得分（0–100）
	RawScore        float64   `gorm:"column:raw_score;not null;default:0" json:"raw_score"`               // 实得分（未归一化）
	EvaluatedWeight float64   `gorm:"column:evaluated_weight;not null;default:0" json:"evaluated_weight"` // 已评估项权重和
	Coverage        float64   `gorm:"column:coverage;not null;default:0" json:"coverage"`                 // 覆盖率 0–1
	Grade           string    `gorm:"column:grade;type:varchar(16);not null" json:"grade"`
	VetoHit         bool      `gorm:"column:veto_hit;not null;default:false" json:"veto_hit"`
	VetoItems       string    `gorm:"column:veto_items;type:text" json:"veto_items"` // JSON 数组：命中否决的项 key
	ItemCount       int       `gorm:"column:item_count;not null;default:0" json:"item_count"`
	EvaluatedCount  int       `gorm:"column:evaluated_count;not null;default:0" json:"evaluated_count"`
	CreatedAt       time.Time `gorm:"column:created_at;not null;autoCreateTime" json:"created_at"`
}

// TableName 指定表名
func (InspectionClusterResult) TableName() string { return "inspection_cluster_result" }

// InspectionItemResult 单项巡检明细（证据值 + 档位 + 得分）
type InspectionItemResult struct {
	ID        int64     `gorm:"column:id;primaryKey;autoIncrement" json:"id"`
	ReportID  int64     `gorm:"column:report_id;not null;index:idx_insp_ir_report" json:"report_id"`
	ClusterID int64     `gorm:"column:cluster_id;not null" json:"cluster_id"`
	ItemKey   string    `gorm:"column:item_key;type:varchar(64);not null" json:"item_key"`
	ItemName  string    `gorm:"column:item_name;type:varchar(128);not null" json:"item_name"`
	Dimension string    `gorm:"column:dimension;type:varchar(64);not null" json:"dimension"`
	Weight    float64   `gorm:"column:weight;not null;default:0" json:"weight"`
	Score     float64   `gorm:"column:score;not null;default:0" json:"score"`
	Level     string    `gorm:"column:level;type:varchar(16);not null" json:"level"`
	Veto      bool      `gorm:"column:veto;not null;default:false" json:"veto"`
	Evidence  string    `gorm:"column:evidence;type:text" json:"evidence"` // JSON：观测值/阈值/说明
	Reason    string    `gorm:"column:reason;type:text" json:"reason"`
	CreatedAt time.Time `gorm:"column:created_at;not null;autoCreateTime" json:"created_at"`
}

// TableName 指定表名
func (InspectionItemResult) TableName() string { return "inspection_item_result" }
