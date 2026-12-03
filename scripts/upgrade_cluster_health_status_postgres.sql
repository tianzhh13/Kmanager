-- 集群健康状态升级脚本
-- 适用于已有 PostgreSQL 14+ 数据库

\c kafka_management;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM information_schema.columns
        WHERE table_schema = 'public'
          AND table_name = 'cluster'
          AND column_name = 'health_status'
    ) THEN
        ALTER TABLE cluster
            ADD COLUMN health_status VARCHAR(32) NOT NULL DEFAULT 'unknown';
    ELSE
        ALTER TABLE cluster
            ALTER COLUMN health_status SET DEFAULT 'unknown';

        UPDATE cluster
        SET health_status = 'unknown'
        WHERE health_status IS NULL
           OR health_status = '';

        ALTER TABLE cluster
            ALTER COLUMN health_status SET NOT NULL;
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS idx_cluster_health_status
    ON cluster(health_status);

SELECT 'Cluster health_status migration completed!' AS message;
