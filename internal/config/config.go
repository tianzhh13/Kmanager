package config

import (
	"fmt"

	"github.com/spf13/viper"
)

// Config 应用配置
type Config struct {
	Server          ServerConfig          `mapstructure:"server"`
	Database        DatabaseConfig        `mapstructure:"database"`
	JWT             JWTConfig             `mapstructure:"jwt"`
	Encryption      EncryptionConfig      `mapstructure:"encryption"`
	Log             LogConfig             `mapstructure:"log"`
	VictoriaMetrics VictoriaMetricsConfig `mapstructure:"victoriametrics"`
	SyncWorker      SyncWorkerConfig      `mapstructure:"syncworker"`
	Collector       CollectorConfig       `mapstructure:"collector"`
	Session         SessionConfig         `mapstructure:"session"`
	Cookie          CookieConfig          `mapstructure:"cookie"`
	CORS            CORSConfig            `mapstructure:"cors"`
	Kerberos        KerberosConfig        `mapstructure:"kerberos"`
	Inspection      InspectionConfig      `mapstructure:"inspection"`
	Audit           AuditConfig           `mapstructure:"audit"`
}

// CookieConfig Cookie 配置
type CookieConfig struct {
	Domain   string `mapstructure:"domain"`    // Cookie 域名，空则自动使用请求域名
	Secure   bool   `mapstructure:"secure"`    // 是否仅 HTTPS 发送，生产环境应为 true
	SameSite string `mapstructure:"same_site"` // Strict, Lax, None
	Path     string `mapstructure:"path"`      // Cookie 路径，默认 /
}

// CORSConfig CORS 配置
type CORSConfig struct {
	AllowedOrigins []string `mapstructure:"allowed_origins"` // 允许的跨域来源列表
}

// KerberosConfig Kerberos 相关配置（Task 15.2：base dir 单一配置源，替代散落硬编码 "./kerberos"）
type KerberosConfig struct {
	BaseDir string `mapstructure:"base_dir"` // keytab/config 落盘根目录，默认 ./kerberos
}

// SessionConfig 会话配置
type SessionConfig struct {
	IdleTimeout int `mapstructure:"idle_timeout"` // 无操作自动登出时间，单位分钟，默认 15
}

// SyncWorkerConfig 数据同步 Worker 配置
type SyncWorkerConfig struct {
	Interval int `mapstructure:"interval"` // 同步间隔，单位秒，默认 30
}

// InspectionConfig 定时巡检配置（P0 巡检模块，2026-12-18）
type InspectionConfig struct {
	Enabled       bool `mapstructure:"enabled"`        // 是否启用定时巡检，默认 true
	QuickHour     int  `mapstructure:"quick_hour"`     // 每日快巡时刻（0–23），默认 8
	DeepWeekday   int  `mapstructure:"deep_weekday"`   // 每周深巡星期（0=周日..6=周六），默认 1（周一）
	DeepHour      int  `mapstructure:"deep_hour"`      // 深巡时刻（0–23），默认 9
	RetentionDays int  `mapstructure:"retention_days"` // 报告保留天数，默认 90
	Concurrency   int  `mapstructure:"concurrency"`    // 单轮巡检并发集群数，默认 5
}

// AuditConfig 审计增强配置（2026-12-21）
type AuditConfig struct {
	FallbackPath   string `mapstructure:"fallback_path"`   // channel 满/DB 失败时的兜底 JSONL 文件路径，空则关闭兜底
	ReplayInterval int    `mapstructure:"replay_interval"` // 兜底回放间隔（秒），默认 300
}

// CollectorConfig 独立数据采集器配置
type CollectorConfig struct {
	Concurrency  int `mapstructure:"concurrency"`   // 并发采集集群数，默认 10
	Interval     int `mapstructure:"interval"`      // 采集间隔，单位秒，默认 30
	AdminTimeout int `mapstructure:"admin_timeout"` // Kafka Admin 阶段超时，单位秒，默认 30
	JMXTimeout   int `mapstructure:"jmx_timeout"`   // JMX 阶段超时，单位秒，默认 15
	WriteTimeout int `mapstructure:"write_timeout"` // VictoriaMetrics 写入超时，单位秒，默认 15
}

// ServerConfig 服务器配置
type ServerConfig struct {
	Port         int    `mapstructure:"port"`
	Mode         string `mapstructure:"mode"` // debug, release
	ReadTimeout  int    `mapstructure:"read_timeout"`
	WriteTimeout int    `mapstructure:"write_timeout"`
	IdleTimeout  int    `mapstructure:"idle_timeout"`
}

// DatabaseConfig 数据库配置
type DatabaseConfig struct {
	Type            string `mapstructure:"type"` // mysql, postgres
	Host            string `mapstructure:"host"`
	Port            int    `mapstructure:"port"`
	Username        string `mapstructure:"username"`
	Password        string `mapstructure:"password"`
	Database        string `mapstructure:"database"`
	SSLMode         string `mapstructure:"ssl_mode"` // MySQL: false/true/custom, PostgreSQL: disable/require/verify-ca/verify-full
	MaxOpenConns    int    `mapstructure:"max_open_conns"`
	MaxIdleConns    int    `mapstructure:"max_idle_conns"`
	ConnMaxLifetime int    `mapstructure:"conn_max_lifetime"` // 秒
}

// JWTConfig JWT 配置
type JWTConfig struct {
	Secret             string `mapstructure:"secret"`
	AccessTokenExpire  int    `mapstructure:"access_token_expire"`  // 秒
	RefreshTokenExpire int    `mapstructure:"refresh_token_expire"` // 秒
	Issuer             string `mapstructure:"issuer"`
}

// EncryptionConfig 加密配置
type EncryptionConfig struct {
	Key string `mapstructure:"key"` // 32 字节的 AES-256 密钥（Base64 编码）
}

// LogConfig 日志配置
type LogConfig struct {
	Level      string `mapstructure:"level"`       // debug, info, warn, error
	Format     string `mapstructure:"format"`      // json, console
	OutputPath string `mapstructure:"output_path"` // stdout, 文件路径
	MaxSize    int    `mapstructure:"max_size"`    // 单个日志文件最大大小，单位 MB，默认 100
	MaxBackups int    `mapstructure:"max_backups"` // 保留的旧日志文件最大数量，默认 5
	MaxAge     int    `mapstructure:"max_age"`     // 保留旧日志文件的最大天数，默认 30
	Compress   bool   `mapstructure:"compress"`    // 是否压缩旧日志文件，默认 true
}

// VictoriaMetricsConfig VictoriaMetrics 配置
// URL 语义统一（单机版默认）：
//   - write_url = 完整导入路径，单机版为 http://<host>:8428/api/v1/import/prometheus
//     （集群版 vmcluster 改为 vminsert 地址，如 http://vminsert:8480/insert/0/prometheus）
//   - query_url = base URL，client 自动拼接 /api/v1/query 与 /api/v1/query_range
//     （集群版改为 vmselect 地址，如 http://vmselect:8481/select/0/prometheus）
type VictoriaMetricsConfig struct {
	WriteURL     string `mapstructure:"write_url"`     // 写入地址：完整导入路径（单机版默认 http://localhost:8428/api/v1/import/prometheus）
	QueryURL     string `mapstructure:"query_url"`     // 查询地址：base URL（client 拼 /api/v1/query(_range)，单机版默认 http://localhost:8428）
	Enabled      bool   `mapstructure:"enabled"`       // 是否启用
	QueryTimeout int    `mapstructure:"query_timeout"` // VM 查询/写入 HTTP 超时，单位秒，默认 30
	WriteRetry   int    `mapstructure:"write_retry"`   // 写失败最大重试次数（封顶 2，退避 100ms/500ms），默认 2
}

// Load 加载配置
func Load() (*Config, error) {
	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AddConfigPath("./configs")
	viper.AddConfigPath(".")

	// 设置默认值
	setDefaults()

	// 读取环境变量
	viper.AutomaticEnv()

	// 读取配置文件
	if err := viper.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); ok {
			// 配置文件不存在，使用默认值
			fmt.Println("Config file not found, using defaults")
		} else {
			return nil, fmt.Errorf("failed to read config: %w", err)
		}
	}

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}

	// 验证配置
	if err := validate(&cfg); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	return &cfg, nil
}

// LoadedConfigFile 返回当前实际加载的配置文件路径。
func LoadedConfigFile() string {
	return viper.ConfigFileUsed()
}

// setDefaults 设置默认配置
func setDefaults() {
	// 服务器默认配置
	viper.SetDefault("server.port", 8080)
	viper.SetDefault("server.mode", "debug")
	viper.SetDefault("server.read_timeout", 30)
	viper.SetDefault("server.write_timeout", 30)
	viper.SetDefault("server.idle_timeout", 60)

	// 数据库默认配置
	viper.SetDefault("database.type", "mysql")
	viper.SetDefault("database.host", "localhost")
	viper.SetDefault("database.port", 3306)
	viper.SetDefault("database.username", "root")
	viper.SetDefault("database.password", "")
	viper.SetDefault("database.database", "kafka_management")
	viper.SetDefault("database.max_open_conns", 50)
	viper.SetDefault("database.max_idle_conns", 10)
	viper.SetDefault("database.conn_max_lifetime", 3600)
	viper.SetDefault("database.ssl_mode", "disable")

	// JWT 默认配置
	viper.SetDefault("jwt.secret", "change-this-secret-key")
	viper.SetDefault("jwt.access_token_expire", 3600)    // 1 小时
	viper.SetDefault("jwt.refresh_token_expire", 604800) // 7 天
	viper.SetDefault("jwt.issuer", "kafka-management-platform")

	// 加密默认配置（需要用户配置）
	viper.SetDefault("encryption.key", "")

	// 日志默认配置
	viper.SetDefault("log.level", "info")
	viper.SetDefault("log.format", "json")
	viper.SetDefault("log.output_path", "stdout")
	viper.SetDefault("log.max_size", 100)
	viper.SetDefault("log.max_backups", 5)
	viper.SetDefault("log.max_age", 30)
	viper.SetDefault("log.compress", true)

	// VictoriaMetrics 默认配置（单机版语义：write_url=完整导入路径，query_url=base URL）
	viper.SetDefault("victoriametrics.write_url", "http://localhost:8428/api/v1/import/prometheus")
	viper.SetDefault("victoriametrics.query_url", "http://localhost:8428")
	viper.SetDefault("victoriametrics.enabled", true)
	viper.SetDefault("victoriametrics.query_timeout", 30) // 查询/写入 HTTP 超时（秒）
	viper.SetDefault("victoriametrics.write_retry", 2)    // 写失败最大重试次数

	// SyncWorker 默认配置
	viper.SetDefault("syncworker.interval", 30)

	// 审计兜底默认配置（channel 满/DB 失败落盘 JSONL，周期回放补录）
	viper.SetDefault("audit.fallback_path", "./data/audit_fallback.jsonl")
	viper.SetDefault("audit.replay_interval", 300)

	// 巡检默认配置（每日 08:00 快巡 + 周一 09:00 深巡）
	viper.SetDefault("inspection.enabled", true)
	viper.SetDefault("inspection.quick_hour", 8)
	viper.SetDefault("inspection.deep_weekday", 1)
	viper.SetDefault("inspection.deep_hour", 9)
	viper.SetDefault("inspection.retention_days", 90)
	viper.SetDefault("inspection.concurrency", 5)

	// Collector 默认配置
	viper.SetDefault("collector.concurrency", 10)
	viper.SetDefault("collector.interval", 30)
	viper.SetDefault("collector.admin_timeout", 30)
	viper.SetDefault("collector.jmx_timeout", 15)
	viper.SetDefault("collector.write_timeout", 15)

	// Session 默认配置
	viper.SetDefault("session.idle_timeout", 15) // 15 分钟

	// CORS 默认配置
	viper.SetDefault("cors.allowed_origins", []string{})

	// Kerberos 默认配置
	viper.SetDefault("kerberos.base_dir", "./kerberos")

	// Cookie 默认配置
	viper.SetDefault("cookie.path", "/")
	viper.SetDefault("cookie.secure", false) // 开发环境 HTTP，生产环境应设为 true
	viper.SetDefault("cookie.same_site", "Lax")
}

// validate 验证配置
func validate(cfg *Config) error {
	if cfg.Server.Port <= 0 || cfg.Server.Port > 65535 {
		return fmt.Errorf("invalid server port: %d", cfg.Server.Port)
	}

	if cfg.Database.Type != "mysql" && cfg.Database.Type != "postgres" {
		return fmt.Errorf("unsupported database type: %s", cfg.Database.Type)
	}

	if cfg.JWT.Secret == "" || cfg.JWT.Secret == "change-this-secret-key" {
		return fmt.Errorf("JWT secret must be configured")
	}

	if cfg.Encryption.Key == "" {
		return fmt.Errorf("encryption key must be configured")
	}

	// 验证加密密钥长度（Base64 编码后应该是 44 字符，对应 32 字节）
	if len(cfg.Encryption.Key) != 44 {
		return fmt.Errorf("encryption key must be 32 bytes (44 characters in Base64)")
	}

	return nil
}
