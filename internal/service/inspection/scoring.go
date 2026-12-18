package inspection

// scoring.go —— 计分与健康分级引擎（纯函数，无 IO）
//
// 规则（与 Boss 确认的设计一致）：
//   - 单项得分：OK=满分，WARN=半分，CRIT=0，UNEVALUATED=不计入；
//   - 归一化：得分 = 实得分 / 已评估权重 × 100（缺数据不等于健康，也不拖累总分）；
//   - 覆盖率 = 已评估权重 / 总权重；覆盖率 < 60% → UNGRADED（数据不足，不予分级）；
//   - 一票否决优先于分数：任一否决项 CRIT → 直接 CRIT；
//   - 分档：≥90 OK，75–89 WARN，<75 CRIT；
//   - 报告整体结论取最差集群（CRIT > WARN > OK；UNGRADED 不升级整体结论）。

import (
	"kafka-management-platform/internal/models"
)

// 分级阈值与覆盖率下限（v1 固定值，后续可配置化）
const (
	GradeThresholdOK   = 90.0
	GradeThresholdWarn = 75.0
	MinCoverage        = 0.6
)

// ClusterScore 单集群计分结果
type ClusterScore struct {
	Score           float64 // 归一化得分（0–100）
	RawScore        float64 // 实得分
	EvaluatedWeight float64 // 已评估项权重和
	Coverage        float64 // 覆盖率 0–1
	Grade           string
	VetoHit         bool
	VetoItems       []string
	EvaluatedCount  int
}

// ScoreCluster 按注册表定义与各项评估结论计分。
// outcomes 缺失的项按 UNEVALUATED 处理（防御性兜底）。
func ScoreCluster(defs []ItemDef, outcomes map[string]Outcome) ClusterScore {
	totalWeight := 0.0
	raw := 0.0
	evaluatedWeight := 0.0
	evaluatedCount := 0
	var vetoItems []string

	for _, def := range defs {
		totalWeight += def.Weight
		outcome, exists := outcomes[def.Key]
		if !exists {
			outcome = Outcome{Level: models.InspectionLevelUnevaluated}
		}
		switch outcome.Level {
		case models.InspectionLevelOK:
			raw += def.Weight
			evaluatedWeight += def.Weight
			evaluatedCount++
		case models.InspectionLevelWarn:
			raw += def.Weight / 2
			evaluatedWeight += def.Weight
			evaluatedCount++
		case models.InspectionLevelCrit:
			evaluatedWeight += def.Weight
			evaluatedCount++
			if def.Veto {
				vetoItems = append(vetoItems, def.Key)
			}
		default: // UNEVALUATED：不计分、不计权重
		}
	}

	cs := ClusterScore{
		RawScore:        raw,
		EvaluatedWeight: evaluatedWeight,
		EvaluatedCount:  evaluatedCount,
		VetoItems:       vetoItems,
		VetoHit:         len(vetoItems) > 0,
	}
	if totalWeight > 0 {
		cs.Coverage = evaluatedWeight / totalWeight
	}
	if evaluatedWeight > 0 {
		cs.Score = raw / evaluatedWeight * 100
	}

	switch {
	case cs.VetoHit:
		cs.Grade = models.InspectionGradeCrit
	case cs.Coverage < MinCoverage:
		cs.Grade = models.InspectionGradeUngraded
	case cs.Score >= GradeThresholdOK:
		cs.Grade = models.InspectionGradeOK
	case cs.Score >= GradeThresholdWarn:
		cs.Grade = models.InspectionGradeWarn
	default:
		cs.Grade = models.InspectionGradeCrit
	}
	return cs
}

// OverallGrade 报告整体结论：最差集群定整体（UNGRADED 不参与升级）。
// 全部 UNGRADED/空 → INSUFFICIENT。
func OverallGrade(grades []string) string {
	hasCrit, hasWarn, hasOK := false, false, false
	for _, g := range grades {
		switch g {
		case models.InspectionGradeCrit:
			hasCrit = true
		case models.InspectionGradeWarn:
			hasWarn = true
		case models.InspectionGradeOK:
			hasOK = true
		}
	}
	switch {
	case hasCrit:
		return models.InspectionGradeCrit
	case hasWarn:
		return models.InspectionGradeWarn
	case hasOK:
		return models.InspectionGradeOK
	default:
		return models.InspectionGradeInsufficient
	}
}
