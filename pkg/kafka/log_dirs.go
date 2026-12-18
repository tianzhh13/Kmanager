package kafka

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"kafka-management-platform/internal/logger"

	"github.com/IBM/sarama"
)

// ErrLogDirsUnsupported 表示 broker 不支持 DescribeLogDirs v4（容量字段 totalBytes/usableBytes
// 自 Kafka 3.3 引入，协议 v4）。低于 3.3 的 broker 会被 sarama restrictApiVersion 自动降版，
// 响应版本 <4 即判定不支持；调用方应将该集群的磁盘巡检项标记为「未评估」，而不是误判为健康。
var ErrLogDirsUnsupported = errors.New("broker does not support DescribeLogDirs v4 (requires Kafka >= 3.3)")

// LogDirCapacity 单个日志目录的容量信息（DescribeLogDirs v4，只读）。
// TotalBytes/UsableBytes 为文件系统总容量/broker 进程视角可用容量（statvfs f_bavail 口径），
// 使用率 = (TotalBytes - UsableBytes) / TotalBytes，比 df Use% 略高（含文件系统保留块），
// 对 80/90 水位阈值偏保守，方向安全。
type LogDirCapacity struct {
	BrokerID    int32
	Path        string
	TotalBytes  int64
	UsableBytes int64
}

// UsageRatio 返回该目录使用率（0~1）。TotalBytes 非法时返回 0。
func (d LogDirCapacity) UsageRatio() float64 {
	if d.TotalBytes <= 0 {
		return 0
	}
	used := d.TotalBytes - d.UsableBytes
	if used < 0 {
		used = 0
	}
	return float64(used) / float64(d.TotalBytes)
}

// ensureLogDirsClient 懒加载磁盘容量专用 client。
//
// 根因记录（2026-12-18 线上排查）：sarama broker.sendInternal 有本地版本闸门
// `if !b.conf.Version.IsAtLeast(rb.requiredVersion()) { return ErrUnsupportedVersion }`，
// 平台全局 Config.Version=V2_8_0_0 < v4 要求的 V3_3_0_0，请求在进程内即被拒绝，
// 错误文案 "kafka server: The version of API is not supported" 极易误判为 broker 拒绝。
// 修复：专用 client 克隆主配置（共享认证/host-mapping dialer/TLS），仅 Version 提至
// V3_3_0_0；不动全局版本，避免影响其他集群其他 API 的版本选择。
// sarama restrictApiVersion 会按 broker ApiVersions 广播范围自动钳制请求版本，
// 老 broker（<3.3）自动降版，不会收到越级请求。
func (c *AdminClient) ensureLogDirsClient() (sarama.Client, error) {
	c.logDirsMu.Lock()
	defer c.logDirsMu.Unlock()
	if c.logDirsClient != nil {
		return c.logDirsClient, nil
	}
	cfg := *c.config // 浅克隆：dialer/TLS/SASL 均为只读共享，仅调整 Version 与元数据超时
	cfg.Version = sarama.V3_3_0_0
	cfg.Metadata.Timeout = 10 * time.Second
	client, err := sarama.NewClient(c.brokers, &cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to create log dirs client: %w", err)
	}
	c.logDirsClient = client
	c.logDirsConfig = &cfg
	return client, nil
}

// DescribeLogDirsCapacity 逐 broker 查询日志目录容量（只读，专用 client，不改全局 Config.Version）。
//
// 实现说明（sarama v1.47.0 源码核实）：
//   - v4 为 flexible 版本，sarama 自动处理 compact 编码与 tagged fields；
//   - 老 broker（<3.3）经 restrictApiVersion 降版后响应 Version<4 → ErrLogDirsUnsupported；
//   - 单目录 ErrorCode 非 0（如日志目录离线）跳过该目录，离线目录本身由 JMX
//     OfflineLogDirectoryCount 巡检项覆盖；
//   - 部分 broker 失败时返回已拿到的数据（部分成功语义），全部失败才返回错误。
func (c *AdminClient) DescribeLogDirsCapacity() ([]LogDirCapacity, error) {
	client, err := c.ensureLogDirsClient()
	if err != nil {
		return nil, err
	}
	brokers := client.Brokers()
	if len(brokers) == 0 {
		return nil, fmt.Errorf("no brokers available for DescribeLogDirs")
	}

	var (
		mu          sync.Mutex
		result      []LogDirCapacity
		errs        []error
		unsupported bool
		wg          sync.WaitGroup
	)

	for _, b := range brokers {
		wg.Add(1)
		go func(b *sarama.Broker) {
			defer wg.Done()
			// 确保连接已建立；空闲被 broker 回收后用专用配置重开（版本闸门要求 conf >= V3_3_0_0）
			if ok, _ := b.Connected(); !ok {
				c.logDirsMu.Lock()
				cfg := c.logDirsConfig
				c.logDirsMu.Unlock()
				if cfg == nil {
					cfg = c.config
				}
				if err := b.Open(cfg); err != nil {
					mu.Lock()
					errs = append(errs, fmt.Errorf("broker %d open: %w", b.ID(), err))
					mu.Unlock()
					return
				}
			}
			resp, err := b.DescribeLogDirs(&sarama.DescribeLogDirsRequest{Version: 4})
			if err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("broker %d: %w", b.ID(), err))
				mu.Unlock()
				return
			}
			// restrictApiVersion 降版说明 broker 不支持 v4（<3.3）
			if resp.Version < 4 {
				mu.Lock()
				unsupported = true
				mu.Unlock()
				return
			}
			if resp.ErrorCode == sarama.ErrUnsupportedVersion {
				mu.Lock()
				unsupported = true
				mu.Unlock()
				return
			}
			if resp.ErrorCode != sarama.ErrNoError {
				mu.Lock()
				errs = append(errs, fmt.Errorf("broker %d: %s", b.ID(), resp.ErrorCode.Error()))
				mu.Unlock()
				return
			}
			local := make([]LogDirCapacity, 0, len(resp.LogDirs))
			for _, dir := range resp.LogDirs {
				if dir.ErrorCode != sarama.ErrNoError {
					logger.Warn("Skipping log dir with error in DescribeLogDirs",
						"broker_id", b.ID(), "path", dir.Path, "error", dir.ErrorCode.Error())
					continue
				}
				// -1 表示 broker 未提供容量（理论上 v4 不会），防御性跳过
				if dir.TotalBytes <= 0 || dir.UsableBytes < 0 {
					continue
				}
				local = append(local, LogDirCapacity{
					BrokerID:    b.ID(),
					Path:        dir.Path,
					TotalBytes:  dir.TotalBytes,
					UsableBytes: dir.UsableBytes,
				})
			}
			mu.Lock()
			result = append(result, local...)
			mu.Unlock()
		}(b)
	}
	wg.Wait()

	if unsupported {
		return nil, ErrLogDirsUnsupported
	}
	if len(result) == 0 {
		if len(errs) > 0 {
			return nil, fmt.Errorf("DescribeLogDirs failed on all brokers: %v", errs[0])
		}
		return nil, fmt.Errorf("DescribeLogDirs returned no usable log dir capacity")
	}
	if len(errs) > 0 {
		logger.Warn("DescribeLogDirs partial failure",
			"collected_dirs", len(result), "failed_brokers", len(errs), "first_error", errs[0])
	}
	return result, nil
}
