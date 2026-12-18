package repository

import (
	"context"
	"time"

	"kafka-management-platform/internal/models"

	"gorm.io/gorm"
)

// InspectionRepository 巡检数据访问接口
type InspectionRepository interface {
	CreateReport(ctx context.Context, report *models.InspectionReport) error
	UpdateReport(ctx context.Context, report *models.InspectionReport) error
	GetReport(ctx context.Context, reportID int64) (*models.InspectionReport, error)
	ListReports(ctx context.Context, reportType string, offset, limit int) ([]*models.InspectionReport, int64, error)
	LatestStartedAt(ctx context.Context, reportType string, since time.Time) (*time.Time, error)
	SaveClusterResults(ctx context.Context, results []*models.InspectionClusterResult) error
	SaveItemResults(ctx context.Context, results []*models.InspectionItemResult) error
	ListClusterResults(ctx context.Context, reportID int64) ([]*models.InspectionClusterResult, error)
	ListItemResults(ctx context.Context, reportID int64, clusterID int64) ([]*models.InspectionItemResult, error)
	ListAllItemResults(ctx context.Context, reportID int64) ([]*models.InspectionItemResult, error)
	DeleteReportsBefore(ctx context.Context, before time.Time) (int64, error)
}

type inspectionRepository struct {
	db *gorm.DB
}

// NewInspectionRepository 创建巡检仓库实例
func NewInspectionRepository(db *gorm.DB) InspectionRepository {
	return &inspectionRepository{db: db}
}

func (r *inspectionRepository) CreateReport(ctx context.Context, report *models.InspectionReport) error {
	return r.db.WithContext(ctx).Create(report).Error
}

func (r *inspectionRepository) UpdateReport(ctx context.Context, report *models.InspectionReport) error {
	return r.db.WithContext(ctx).Save(report).Error
}

func (r *inspectionRepository) GetReport(ctx context.Context, reportID int64) (*models.InspectionReport, error) {
	var report models.InspectionReport
	if err := r.db.WithContext(ctx).First(&report, reportID).Error; err != nil {
		return nil, err
	}
	return &report, nil
}

func (r *inspectionRepository) ListReports(ctx context.Context, reportType string, offset, limit int) ([]*models.InspectionReport, int64, error) {
	var reports []*models.InspectionReport
	var total int64
	query := r.db.WithContext(ctx).Model(&models.InspectionReport{})
	if reportType != "" {
		query = query.Where("report_type = ?", reportType)
	}
	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}
	err := query.Offset(offset).Limit(limit).Order("started_at DESC").Find(&reports).Error
	return reports, total, err
}

// LatestStartedAt 返回 since 之后该类型最近一次巡检的开始时间（无则 nil），
// 供调度器判断「今天是否已跑过」，进程重启后不重复触发。
func (r *inspectionRepository) LatestStartedAt(ctx context.Context, reportType string, since time.Time) (*time.Time, error) {
	var report models.InspectionReport
	err := r.db.WithContext(ctx).
		Where("report_type = ? AND started_at >= ?", reportType, since).
		Order("started_at DESC").First(&report).Error
	if err != nil {
		if err == gorm.ErrRecordNotFound {
			return nil, nil
		}
		return nil, err
	}
	return &report.StartedAt, nil
}

func (r *inspectionRepository) SaveClusterResults(ctx context.Context, results []*models.InspectionClusterResult) error {
	if len(results) == 0 {
		return nil
	}
	return r.db.WithContext(ctx).CreateInBatches(results, 100).Error
}

func (r *inspectionRepository) SaveItemResults(ctx context.Context, results []*models.InspectionItemResult) error {
	if len(results) == 0 {
		return nil
	}
	return r.db.WithContext(ctx).CreateInBatches(results, 200).Error
}

func (r *inspectionRepository) ListClusterResults(ctx context.Context, reportID int64) ([]*models.InspectionClusterResult, error) {
	var results []*models.InspectionClusterResult
	err := r.db.WithContext(ctx).Where("report_id = ?", reportID).
		Order("CASE grade WHEN 'CRIT' THEN 0 WHEN 'WARN' THEN 1 WHEN 'UNGRADED' THEN 2 ELSE 3 END, score ASC").
		Find(&results).Error
	return results, err
}

func (r *inspectionRepository) ListItemResults(ctx context.Context, reportID int64, clusterID int64) ([]*models.InspectionItemResult, error) {
	var results []*models.InspectionItemResult
	err := r.db.WithContext(ctx).Where("report_id = ? AND cluster_id = ?", reportID, clusterID).
		Order("id ASC").Find(&results).Error
	return results, err
}

func (r *inspectionRepository) ListAllItemResults(ctx context.Context, reportID int64) ([]*models.InspectionItemResult, error) {
	var results []*models.InspectionItemResult
	err := r.db.WithContext(ctx).Where("report_id = ?", reportID).Order("cluster_id ASC, id ASC").Find(&results).Error
	return results, err
}

// DeleteReportsBefore 清理过期报告（先删明细再删主表，避免孤儿行）
func (r *inspectionRepository) DeleteReportsBefore(ctx context.Context, before time.Time) (int64, error) {
	var ids []int64
	if err := r.db.WithContext(ctx).Model(&models.InspectionReport{}).
		Where("started_at < ?", before).Pluck("report_id", &ids).Error; err != nil {
		return 0, err
	}
	if len(ids) == 0 {
		return 0, nil
	}
	if err := r.db.WithContext(ctx).Where("report_id IN ?", ids).Delete(&models.InspectionItemResult{}).Error; err != nil {
		return 0, err
	}
	if err := r.db.WithContext(ctx).Where("report_id IN ?", ids).Delete(&models.InspectionClusterResult{}).Error; err != nil {
		return 0, err
	}
	res := r.db.WithContext(ctx).Where("report_id IN ?", ids).Delete(&models.InspectionReport{})
	return res.RowsAffected, res.Error
}
