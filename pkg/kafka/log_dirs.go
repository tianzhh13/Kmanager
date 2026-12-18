package kafka

import (
	"errors"
	"fmt"
	"sync"

	"kafka-management-platform/internal/logger"

	"github.com/IBM/sarama"
)

// ErrLogDirsUnsupported 表示 broker 不支持 DescribeLogDirs v4（容量字段 totalBytes/usableBytes
// 自 Kafka 3.3 引入，协议 v4）。低于 3.3 的 broker 会返回 UNSUPPORTED_VERSION，
// 调用方应将该集群的磁盘巡检项标记为「未评估」，而不是误判为健康。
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

// DescribeLogDirsCapacity 逐 broker 查询日志目录容量（只读，复用现有连接，不改动全局 Config.Version）。
//
// 实现说明（2026-12-18，sarama v1.47.0 源码核实）：
//   - clusterAdmin.DescribeLogDirs 的请求版本由 Config.Version 决定（平台固定 V2_8_0_0 → v2，
//     无容量字段），因此这里直接走 broker 级请求显式发 v4；
//   - v4 为 flexible 版本，sarama 自动处理 compact 编码与 tagged fields；
//   - 老 broker（<3.3）返回顶层 ErrorCode=UNSUPPORTED_VERSION → 返回 ErrLogDirsUnsupported；
//   - 单目录 ErrorCode 非 0（如日志目录离线）跳过该目录，离线目录本身由 JMX
//     OfflineLogDirectoryCount 巡检项覆盖；
//   - 部分 broker 失败时返回已拿到的数据（部分成功语义），全部失败才返回错误。
func (c *AdminClient) DescribeLogDirsCapacity() ([]LogDirCapacity, error) {
	brokers := c.client.Brokers()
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
			// 确保连接已建立（池化 client 通常已连接，半死连接由 net 超时兜底）
			if ok, _ := b.Connected(); !ok {
				if err := b.Open(c.config); err != nil {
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
