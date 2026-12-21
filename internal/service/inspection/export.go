package inspection

// export.go —— 巡检报告文本导出（固定模板，与现行巡检口径三套骨架一致：
// 头部(类型/时间/范围/数据源) → 概览/结论 → 明细 → 尾部收敛，可直接进周报）

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"kafka-management-platform/internal/models"
)

// ExportText 渲染报告文本
func (s *Service) ExportText(ctx context.Context, reportID int64) (string, error) {
	report, clusters, err := s.GetReportDetail(ctx, reportID)
	if err != nil {
		return "", err
	}
	allItems, err := s.repo.ListAllItemResults(ctx, reportID)
	if err != nil {
		return "", err
	}
	itemsByCluster := make(map[int64][]*models.InspectionItemResult)
	for _, it := range allItems {
		itemsByCluster[it.ClusterID] = append(itemsByCluster[it.ClusterID], it)
	}

	typeName := "快速巡检"
	if report.ReportType == models.InspectionTypeDeep {
		typeName = "深度巡检"
	}
	triggerName := "手动"
	if report.TriggerType == models.InspectionTriggerScheduled {
		triggerName = "定时"
	}

	var b strings.Builder
	fmt.Fprintf(&b, "══ Kafka %s报告（%s触发）══\n", typeName, triggerName)
	fmt.Fprintf(&b, "时间: %s    范围: 台账口径（平台注册 active 集群，%d 个）    数据源: kmanager VictoriaMetrics\n",
		report.StartedAt.Format("2006-01-02 15:04:05"), report.ClusterCount)
	if report.Status != models.InspectionStatusCompleted {
		fmt.Fprintf(&b, "状态: %s    %s\n", report.Status, report.ErrorMsg)
		return b.String(), nil
	}
	fmt.Fprintf(&b, "整体结论: [%s]    (OK=%d WARN=%d CRIT=%d 未分级=%d)\n",
		report.OverallGrade, report.OKCount, report.WarnCount, report.CritCount, report.UngradedCount)
	b.WriteString("───\n")

	var okNames []string
	for _, cr := range clusters {
		if cr.Grade == models.InspectionGradeOK {
			okNames = append(okNames, cr.ClusterName)
			continue
		}
		vetoNote := ""
		if cr.VetoHit {
			vetoNote = fmt.Sprintf("    否决: %s", strings.Join(splitVetoItems(cr.VetoItems), ", "))
		}
		fmt.Fprintf(&b, " [%s] %s    得分 %.1f    覆盖率 %.0f%%%s\n",
			cr.Grade, cr.ClusterName, cr.Score, cr.Coverage*100, vetoNote)
		for _, it := range itemsByCluster[cr.ClusterID] {
			if it.Level == models.InspectionLevelOK {
				continue
			}
			mark := it.Level
			if it.Level == models.InspectionLevelUnevaluated {
				mark = "未评估"
			}
			fmt.Fprintf(&b, "   [%s] %s（%g分）: %s\n", mark, it.ItemName, it.Weight, it.Reason)
		}
	}
	b.WriteString("───\n")
	if len(okNames) > 0 {
		fmt.Fprintf(&b, "全部正常（%d 个集群）: %s\n", len(okNames), strings.Join(okNames, " / "))
	}
	b.WriteString("计分口径: 总分100扣分制（OK满分/WARN扣半/CRIT扣光），缺数据项未评估并按已评估权重归一化；\n")
	b.WriteString("          覆盖率<60%不予分级；一票否决（Controller/Offline分区/Broker缺失/日志目录离线/unclean选举）直接CRIT；\n")
	b.WriteString("          分档 ≥90 OK / 75–89 WARN / <75 CRIT；整体结论取最差集群。\n")
	if report.ReportType == models.InspectionTypeDeep {
		b.WriteString("深巡口径: URP 持续≥30min 升 CRIT；Lag 较 1h 前翻倍且>5min 判持续恶化；broker 7 天掉线恢复抖动检测；\n")
		b.WriteString("          unclean 选举回看 7 天；磁盘趋势 30d 窗口；ISR shrink 6h 窗口；请求错误 1h 平滑。\n")
		b.WriteString("深巡审计: 额外 8 项发现（低副本/僵尸Topic/僵尸消费组/迁移卡住/删除卡住/重启事件/rebalance风暴/采集质量），\n")
		b.WriteString("          只出发现不计分不否决，CRIT/WARN 发现见各集群明细 [深巡审计] 行。\n")
	}
	return b.String(), nil
}

func splitVetoItems(jsonArr string) []string {
	var items []string
	if err := json.Unmarshal([]byte(jsonArr), &items); err != nil {
		return nil
	}
	return items
}
