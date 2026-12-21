package inspection

// service.go —— 巡检执行服务：台账范围枚举 → 批量取数 → 计分分级 → 落库 → 保留期清理。
// 调度：每日快巡（默认 08:00）+ 每周深巡（默认周一 09:00），分钟级 ticker 检查，
// 以 DB 中「当日是否已有同类型报告」去重，进程重启不重复触发。

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"kafka-management-platform/internal/config"
	"kafka-management-platform/internal/logger"
	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
	"kafka-management-platform/internal/service/monitor"
)

// Service 巡检服务
type Service struct {
	cfg         *config.Config
	clusterRepo repository.ClusterRepository
	repo        repository.InspectionRepository
	monitorSvc  *monitor.Service
	running     atomic.Bool
	stopCh      chan struct{}
	stopOnce    sync.Once
}

// NewService 创建巡检服务
func NewService(cfg *config.Config, clusterRepo repository.ClusterRepository, repo repository.InspectionRepository, monitorSvc *monitor.Service) *Service {
	return &Service{
		cfg:         cfg,
		clusterRepo: clusterRepo,
		repo:        repo,
		monitorSvc:  monitorSvc,
		stopCh:      make(chan struct{}),
	}
}

// Trigger 触发一次巡检（异步执行，立即返回报告 ID）。
// 同一进程内同时只允许一次巡检在跑（调度与手动互斥）。
func (s *Service) Trigger(reportType, username string) (int64, error) {
	if reportType != models.InspectionTypeQuick && reportType != models.InspectionTypeDeep {
		return 0, fmt.Errorf("invalid report type: %s", reportType)
	}
	if !s.running.CompareAndSwap(false, true) {
		return 0, fmt.Errorf("inspection already running")
	}
	trigger := models.InspectionTriggerManual
	if username == "scheduler" {
		trigger = models.InspectionTriggerScheduled
	}
	report := &models.InspectionReport{
		ReportType:  reportType,
		TriggerType: trigger,
		Status:      models.InspectionStatusRunning,
		Scope:       "ledger",
		CreatedBy:   username,
		StartedAt:   time.Now(),
	}
	if err := s.repo.CreateReport(context.Background(), report); err != nil {
		s.running.Store(false)
		return 0, fmt.Errorf("failed to create inspection report: %w", err)
	}
	go s.execute(report)
	return report.ReportID, nil
}

// execute 执行巡检全流程（后台 goroutine）
func (s *Service) execute(report *models.InspectionReport) {
	defer s.running.Store(false)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	fail := func(err error) {
		now := time.Now()
		report.Status = models.InspectionStatusFailed
		report.ErrorMsg = err.Error()
		report.FinishedAt = &now
		if uerr := s.repo.UpdateReport(context.Background(), report); uerr != nil {
			logger.Error("Failed to mark inspection report failed", "report_id", report.ReportID, "error", uerr)
		}
		logger.Error("Inspection failed", "report_id", report.ReportID, "error", err)
	}

	clusters, err := s.listLedgerClusters(ctx)
	if err != nil {
		fail(err)
		return
	}
	if len(clusters) == 0 {
		fail(fmt.Errorf("no active clusters in ledger"))
		return
	}
	report.ClusterCount = len(clusters)

	concurrency := s.cfg.Inspection.Concurrency
	if concurrency <= 0 {
		concurrency = 5
	}
	sem := make(chan struct{}, concurrency)
	var (
		mu          sync.Mutex
		clusterRows []*models.InspectionClusterResult
		itemRows    []*models.InspectionItemResult
		grades      []string
	)
	var wg sync.WaitGroup
	for _, cl := range clusters {
		wg.Add(1)
		go func(cl *models.Cluster) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			cr, items := s.evaluateCluster(ctx, cl, report.ReportType)
			bindReportID(report.ReportID, cr, items)
			mu.Lock()
			clusterRows = append(clusterRows, cr)
			itemRows = append(itemRows, items...)
			grades = append(grades, cr.Grade)
			mu.Unlock()
		}(cl)
	}
	wg.Wait()

	if err := s.repo.SaveClusterResults(ctx, clusterRows); err != nil {
		fail(fmt.Errorf("save cluster results: %w", err))
		return
	}
	if err := s.repo.SaveItemResults(ctx, itemRows); err != nil {
		fail(fmt.Errorf("save item results: %w", err))
		return
	}

	for _, cr := range clusterRows {
		switch cr.Grade {
		case models.InspectionGradeOK:
			report.OKCount++
		case models.InspectionGradeWarn:
			report.WarnCount++
		case models.InspectionGradeCrit:
			report.CritCount++
		default:
			report.UngradedCount++
		}
	}
	report.OverallGrade = OverallGrade(grades)
	now := time.Now()
	report.Status = models.InspectionStatusCompleted
	report.FinishedAt = &now
	if err := s.repo.UpdateReport(ctx, report); err != nil {
		logger.Error("Failed to finalize inspection report", "report_id", report.ReportID, "error", err)
		return
	}
	logger.Info("Inspection completed",
		"report_id", report.ReportID, "type", report.ReportType,
		"clusters", report.ClusterCount, "overall", report.OverallGrade,
		"ok", report.OKCount, "warn", report.WarnCount, "crit", report.CritCount, "ungraded", report.UngradedCount)

	// 保留期清理（失败不影响本次报告）
	retention := s.cfg.Inspection.RetentionDays
	if retention <= 0 {
		retention = 90
	}
	if n, err := s.repo.DeleteReportsBefore(ctx, time.Now().AddDate(0, 0, -retention)); err != nil {
		logger.Warn("Inspection retention cleanup failed", "error", err)
	} else if n > 0 {
		logger.Info("Inspection retention cleanup", "deleted_reports", n)
	}
}

// listLedgerClusters 台账口径：平台注册的 active 集群。
// 旁采集集群（仅存在于 Prometheus up{job="kafka"} 的 kafka-a/kafka-b 等）不在平台台账内，
// 天然被排除——巡检范围以平台集群表为唯一权威清单。
func (s *Service) listLedgerClusters(ctx context.Context) ([]*models.Cluster, error) {
	all, _, err := s.clusterRepo.List(ctx, 0, 10000)
	if err != nil {
		return nil, fmt.Errorf("list ledger clusters: %w", err)
	}
	active := make([]*models.Cluster, 0, len(all))
	for _, cl := range all {
		if cl.Status == models.ClusterStatusActive {
			active = append(active, cl)
		}
	}
	return active, nil
}

// bindReportID 将明细行绑定到报告（修复 2026-12-18：此前明细未赋 ReportID，
// 全部以 report_id=0 落库，导致报告详情按 report_id 查询为空）。
func bindReportID(reportID int64, cr *models.InspectionClusterResult, items []*models.InspectionItemResult) {
	if cr != nil {
		cr.ReportID = reportID
	}
	for _, it := range items {
		if it != nil {
			it.ReportID = reportID
		}
	}
}

// evaluateCluster 单集群评估：逐项取数 → 评估 → 计分。
// reportType=deep 时：① 挂载 DeepEvaluate 的项追加范围/即时复核（deep.go）；
// ② 额外执行 8 项深巡审计（deep_audit.go，Weight=0 只出发现不计分不否决）。
func (s *Service) evaluateCluster(ctx context.Context, cl *models.Cluster, reportType string) (*models.InspectionClusterResult, []*models.InspectionItemResult) {
	outcomes := make(map[string]Outcome, len(Items))
	items := make([]*models.InspectionItemResult, 0, len(Items))

	for _, def := range Items {
		values := s.queryValues(ctx, cl.ClusterID, def.Queries)
		outcome := def.Evaluate(values)
		if reportType == models.InspectionTypeDeep && def.DeepEvaluate != nil {
			deep := s.queryDeep(ctx, cl.ClusterID, def.DeepQueries)
			outcome = def.DeepEvaluate(values, deep)
		}
		outcomes[def.Key] = outcome

		evidenceJSON, _ := json.Marshal(outcome.Evidence)
		items = append(items, &models.InspectionItemResult{
			ClusterID: cl.ClusterID,
			ItemKey:   def.Key,
			ItemName:  def.Name,
			Dimension: def.Dimension,
			Weight:    def.Weight,
			Level:     outcome.Level,
			Veto:      def.Veto && outcome.Level == models.InspectionLevelCrit,
			Evidence:  string(evidenceJSON),
			Reason:    outcome.Reason,
		})
	}

	cs := ScoreCluster(Items, outcomes)
	for _, it := range items {
		switch it.Level {
		case models.InspectionLevelOK:
			it.Score = it.Weight
		case models.InspectionLevelWarn:
			it.Score = it.Weight / 2
		default:
			it.Score = 0
		}
	}

	// 深巡审计层：只出发现，不计分不否决（Weight=0，不进 ScoreCluster）
	if reportType == models.InspectionTypeDeep {
		for _, a := range AuditItems {
			values := s.queryValues(ctx, cl.ClusterID, a.Queries)
			var entities []string
			if a.ListQuery != "" {
				raw, err := s.monitorSvc.QueryMetricsInstant(ctx, renderPromQL(a.ListQuery, cl.ClusterID))
				if err != nil {
					logger.Debug("Inspection audit list query failed", "cluster_id", cl.ClusterID, "audit", a.Key, "error", err)
				} else {
					entities = extractEntities(parseInstantSeries(raw))
				}
			}
			outcome := a.Evaluate(values, entities)
			evidenceJSON, _ := json.Marshal(outcome.Evidence)
			items = append(items, auditOutcomeToItem(cl.ClusterID, a, outcome, string(evidenceJSON)))
		}
	}

	vetoJSON, _ := json.Marshal(cs.VetoItems)
	cr := &models.InspectionClusterResult{
		ClusterID:       cl.ClusterID,
		ClusterName:     cl.ClusterName,
		Score:           cs.Score,
		RawScore:        cs.RawScore,
		EvaluatedWeight: cs.EvaluatedWeight,
		Coverage:        cs.Coverage,
		Grade:           cs.Grade,
		VetoHit:         cs.VetoHit,
		VetoItems:       string(vetoJSON),
		ItemCount:       len(Items),
		EvaluatedCount:  cs.EvaluatedCount,
	}
	return cr, items
}

// queryValues 执行一组即时查询；单条失败/无数据记 nil（对应项 UNEVALUATED），
// 不以 0 值伪装（与 collector 失败语义一致）。
func (s *Service) queryValues(ctx context.Context, clusterID int64, queries []QuerySpec) Values {
	values := make(Values, len(queries))
	for _, q := range queries {
		promql := renderPromQL(q.PromQL, clusterID)
		raw, err := s.monitorSvc.QueryMetricsInstant(ctx, promql)
		if err != nil {
			logger.Debug("Inspection query failed", "cluster_id", clusterID, "query", q.Name, "error", err)
			values[q.Name] = nil
			continue
		}
		values[q.Name] = parseInstantScalar(raw)
	}
	return values
}

// queryDeep 执行深巡附加查询：RangeWindow>0 走范围查询（回看窗口），否则即时查询。
// 失败/无数据的序列记为空，由 DeepEvaluate 自行降级（不伪装）。
func (s *Service) queryDeep(ctx context.Context, clusterID int64, specs []DeepQuerySpec) *DeepData {
	d := &DeepData{Instant: make(Values, len(specs)), Ranges: make(map[string][]Sample)}
	for _, q := range specs {
		promql := renderPromQL(q.PromQL, clusterID)
		if q.RangeWindow > 0 {
			step := q.Step
			if step == "" {
				step = "1m"
			}
			end := time.Now()
			raw, err := s.monitorSvc.QueryMetricsRange(ctx, promql, end.Add(-q.RangeWindow), end, step)
			if err != nil {
				logger.Debug("Inspection deep range query failed", "cluster_id", clusterID, "query", q.Name, "error", err)
				continue
			}
			d.Ranges[q.Name] = parseRangeSamples(raw)
		} else {
			raw, err := s.monitorSvc.QueryMetricsInstant(ctx, promql)
			if err != nil {
				logger.Debug("Inspection deep instant query failed", "cluster_id", clusterID, "query", q.Name, "error", err)
				continue
			}
			d.Instant[q.Name] = parseInstantScalar(raw)
		}
	}
	return d
}

// promRangeResponse Prometheus/VM 范围查询响应（matrix）
type promRangeResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Values [][]interface{} `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// parseRangeSamples 解析范围查询首条序列（深巡范围查询均为聚合单序列）；
// 空结果/畸形响应返回 nil。时间戳取整秒，值过滤 NaN/Inf。
func parseRangeSamples(raw []byte) []Sample {
	var resp promRangeResponse
	if err := json.Unmarshal(raw, &resp); err != nil || resp.Status != "success" {
		return nil
	}
	if len(resp.Data.Result) == 0 {
		return nil
	}
	samples := make([]Sample, 0, len(resp.Data.Result[0].Values))
	for _, pair := range resp.Data.Result[0].Values {
		if len(pair) < 2 {
			continue
		}
		tf, okT := pair[0].(float64)
		vs, okV := pair[1].(string)
		if !okT || !okV {
			continue
		}
		v, err := strconv.ParseFloat(vs, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			continue
		}
		samples = append(samples, Sample{T: int64(tf), V: v})
	}
	return samples
}

// promInstantResponse Prometheus/VM 即时查询响应（vector 单值）
type promInstantResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Value []interface{} `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// parseInstantScalar 解析即时查询标量；空结果/NaN/Inf 返回 nil（无数据）
func parseInstantScalar(raw []byte) *float64 {
	var resp promInstantResponse
	if err := json.Unmarshal(raw, &resp); err != nil || resp.Status != "success" {
		return nil
	}
	if len(resp.Data.Result) == 0 || len(resp.Data.Result[0].Value) < 2 {
		return nil
	}
	str, okk := resp.Data.Result[0].Value[1].(string)
	if !okk {
		return nil
	}
	f, err := strconv.ParseFloat(str, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return nil
	}
	return &f
}

// promVectorResponse 即时查询多序列响应（审计实体清单用，带标签）
type promVectorResponse struct {
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  []interface{}     `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// parseInstantSeries 解析即时查询全部序列（标签+值）；空/畸形返回 nil，NaN/Inf 过滤。
func parseInstantSeries(raw []byte) []SeriesEntity {
	var resp promVectorResponse
	if err := json.Unmarshal(raw, &resp); err != nil || resp.Status != "success" {
		return nil
	}
	if len(resp.Data.Result) == 0 {
		return nil
	}
	out := make([]SeriesEntity, 0, len(resp.Data.Result))
	for _, r := range resp.Data.Result {
		if len(r.Value) < 2 {
			continue
		}
		str, okk := r.Value[1].(string)
		if !okk {
			continue
		}
		f, err := strconv.ParseFloat(str, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			continue
		}
		out = append(out, SeriesEntity{Labels: r.Metric, Value: f})
	}
	return out
}

// ── 调度器 ──────────────────────────────────────────────────────────────

// StartScheduler 启动定时巡检（每日快巡 + 每周深巡）。Enabled=false 时不启动。
func (s *Service) StartScheduler() {
	if !s.cfg.Inspection.Enabled {
		logger.Info("Inspection scheduler disabled by config")
		return
	}
	go s.schedulerLoop()
	logger.Info("Inspection scheduler started",
		"quick_hour", s.cfg.Inspection.QuickHour,
		"deep_weekday", s.cfg.Inspection.DeepWeekday,
		"deep_hour", s.cfg.Inspection.DeepHour)
}

// StopScheduler 停止调度器
func (s *Service) StopScheduler() {
	s.stopOnce.Do(func() { close(s.stopCh) })
}

func (s *Service) schedulerLoop() {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case now := <-ticker.C:
			s.maybeRunScheduled(now)
		}
	}
}

func (s *Service) maybeRunScheduled(now time.Time) {
	dayStart := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	tryRun := func(reportType string) {
		last, err := s.repo.LatestStartedAt(ctx, reportType, dayStart)
		if err != nil {
			logger.Warn("Inspection scheduler dedup check failed", "type", reportType, "error", err)
			return
		}
		if last != nil {
			return // 今天已跑过
		}
		if _, err := s.Trigger(reportType, "scheduler"); err != nil {
			logger.Debug("Inspection scheduled trigger skipped", "type", reportType, "error", err)
		}
	}

	// 分钟级 ticker 可能漂移，用 5 分钟窗口 + DB 去重保证恰好一次
	if now.Hour() == s.cfg.Inspection.QuickHour && now.Minute() < 5 {
		tryRun(models.InspectionTypeQuick)
	}
	if int(now.Weekday()) == s.cfg.Inspection.DeepWeekday && now.Hour() == s.cfg.Inspection.DeepHour && now.Minute() < 5 {
		tryRun(models.InspectionTypeDeep)
	}
}

// ── 查询接口（供 handler）────────────────────────────────────────────────

// ListReports 报告分页列表
func (s *Service) ListReports(ctx context.Context, reportType string, offset, limit int) ([]*models.InspectionReport, int64, error) {
	return s.repo.ListReports(ctx, reportType, offset, limit)
}

// GetReportDetail 报告 + 集群结果
func (s *Service) GetReportDetail(ctx context.Context, reportID int64) (*models.InspectionReport, []*models.InspectionClusterResult, error) {
	report, err := s.repo.GetReport(ctx, reportID)
	if err != nil {
		return nil, nil, err
	}
	clusters, err := s.repo.ListClusterResults(ctx, reportID)
	if err != nil {
		return nil, nil, err
	}
	return report, clusters, nil
}

// GetClusterItems 单集群巡检项明细
func (s *Service) GetClusterItems(ctx context.Context, reportID, clusterID int64) ([]*models.InspectionItemResult, error) {
	return s.repo.ListItemResults(ctx, reportID, clusterID)
}

// IsRunning 是否有巡检在跑
func (s *Service) IsRunning() bool { return s.running.Load() }
