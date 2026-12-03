-- 集群健康状态升级脚本
-- 适用于已有 MySQL 8.0+ 数据库

USE kafka_management;

-- 兼容已有 cluster 表：没有 health_status 时补列。
SET @column_exists = (
    SELECT COUNT(*)
    FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cluster'
      AND COLUMN_NAME = 'health_status'
);
SET @add_column_sql = IF(
    @column_exists = 0,
    "ALTER TABLE `cluster` ADD COLUMN `health_status` VARCHAR(32) NOT NULL DEFAULT 'unknown' COMMENT '健康状态：healthy/degraded/unhealthy/unknown' AFTER `status`",
    'SELECT 1'
);
PREPARE add_health_status_column FROM @add_column_sql;
EXECUTE add_health_status_column;
DEALLOCATE PREPARE add_health_status_column;

-- 确保已有数据先初始化为 unknown，再等待 Collector 更新实际状态。
UPDATE `cluster`
SET `health_status` = 'unknown'
WHERE `health_status` IS NULL
   OR `health_status` = '';

-- 兼容已有索引：没有 idx_health_status 时补索引。
SET @index_exists = (
    SELECT COUNT(*)
    FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'cluster'
      AND INDEX_NAME = 'idx_health_status'
);
SET @add_index_sql = IF(
    @index_exists = 0,
    'ALTER TABLE `cluster` ADD INDEX `idx_health_status` (`health_status`)',
    'SELECT 1'
);
PREPARE add_health_status_index FROM @add_index_sql;
EXECUTE add_health_status_index;
DEALLOCATE PREPARE add_health_status_index;

SELECT 'Cluster health_status migration completed!' AS message;
