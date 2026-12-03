package models

import (
	"time"
)

// AuthType 认证类型
type AuthType string

const (
	AuthTypeNone      AuthType = "none"      // 无认证
	AuthTypePlaintext AuthType = "plaintext" // 明文传输
	AuthTypeSCRAM     AuthType = "scram"     // SCRAM 认证
	AuthTypeKerberos  AuthType = "kerberos"  // Kerberos 认证
)

// ClusterStatus 集群状态（管理员控制的静态状态：启用/禁用/下线）
type ClusterStatus string

const (
	ClusterStatusActive      ClusterStatus = "active"
	ClusterStatusInactive    ClusterStatus = "inactive"
	ClusterStatusUnreachable ClusterStatus = "unreachable"
)

// ClusterHealthStatus 集群健康状态（采集器根据连通性自动评估）
type ClusterHealthStatus string

const (
	ClusterHealthHealthy   ClusterHealthStatus = "healthy"   // Kafka 可连 + JMX 可采集
	ClusterHealthUnhealthy ClusterHealthStatus = "unhealthy" // Kafka 不可连 AND JMX 不可采集
	ClusterHealthDegraded  ClusterHealthStatus = "degraded"  // 仅一方异常（Kafka 可连但 JMX 不可采集，或反之）
	ClusterHealthUnknown   ClusterHealthStatus = "unknown"   // 尚未采集或采集器未运行
)

// Cluster 集群模型
type Cluster struct {
	ClusterID        int64               `gorm:"column:cluster_id;primaryKey;autoIncrement" json:"cluster_id"`
	ClusterName      string              `gorm:"column:cluster_name;type:varchar(128);not null;index:idx_cluster_name" json:"cluster_name"`
	BootstrapServers string              `gorm:"column:bootstrap_servers;type:text;not null" json:"bootstrap_servers"`
	AuthType         AuthType            `gorm:"column:auth_type;type:varchar(32);not null;default:none" json:"auth_type"`
	SASLMechanism    string              `gorm:"column:sasl_mechanism;type:varchar(32)" json:"sasl_mechanism"` // SASL 机制：PLAIN/SCRAM-SHA-256/SCRAM-SHA-512，用于前端过滤
	AuthConfig       string              `gorm:"column:auth_config;type:text" json:"-"`                        // 加密存储的认证配置（JSON）
	JMXExporterURLs  string              `gorm:"column:jmx_exporter_url;type:text" json:"jmx_exporter_urls"`   // JMX Exporter HTTP 地址列表，逗号分隔（如 http://broker1:7071,http://broker2:7071）
	Status           ClusterStatus       `gorm:"column:status;type:varchar(32);not null;default:active;index:idx_status" json:"status"`
	HealthStatus     ClusterHealthStatus `gorm:"column:health_status;type:varchar(32);not null;default:unknown;index:idx_health_status" json:"health_status"`
	Description      string              `gorm:"column:description;type:text" json:"description"`
	CreatedBy        int64               `gorm:"column:created_by;not null" json:"created_by"`
	CreatedAt        time.Time           `gorm:"column:created_at;not null;autoCreateTime" json:"created_at"`
	UpdatedAt        time.Time           `gorm:"column:updated_at;not null;autoUpdateTime" json:"updated_at"`
}

// TableName 指定表名
func (Cluster) TableName() string {
	return "cluster"
}
