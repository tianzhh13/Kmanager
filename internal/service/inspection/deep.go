package inspection

// deep.go —— 深巡差异化（2026-12-21）
//
// 快巡 = 17 项即时值快照；深巡 = 同样 17 项 + 持续性/趋势判定（范围查询回看）。
// 差异落在 7 项：
//   - under_replicated：URP 持续 ≥30min 升 CRIT（快巡仅看即时占比）
//   - lag_catchup：追平时间较 1h 前翻倍且 >5min → 「持续恶化」升 CRIT
//   - broker_online：7 天内最小在线数 < 预期 → 掉线又恢复的抖动 WARN
//   - controller_stability：unclean 选举回看 7 天（快巡 24h）
//   - disk_trend：预计写满天数用 30d 趋势窗口（快巡 7d）
//   - isr_stability：shrink 速率用 6h 窗口（快巡 30m）
//   - request_errors：错误率用 1h 平滑窗口（快巡 5m）
//
// 实现：init() 按 key 给 Items 挂 DeepQueries/DeepEvaluate；
// 深巡执行时先跑即时 Queries，再跑 DeepQueries（范围/即时），交给 DeepEvaluate 复核。
// 未挂 DeepEvaluate 的项深巡与快巡口径一致。

import (
	"fmt"
	"time"

	"kafka-management-platform/internal/models"
)

// DeepQuerySpec 深巡附加查询。
// RangeWindow > 0：范围查询（回看 now-Window ~ now，步长 Step）；
// RangeWindow = 0：即时查询（可含 min_over_time/increase 等范围选择器）。
type DeepQuerySpec struct {
	Name        string
	PromQL      string
	RangeWindow time.Duration
	Step        string
}

// Sample 范围序列采样点（unix 秒 + 值）
type Sample struct {
	T int64
	V float64
}

// DeepData 深巡附加数据：即时值 + 范围序列
type DeepData struct {
	Instant Values
	Ranges  map[string][]Sample
}

// longestAbove 序列值 > threshold 的最长连续持续时长。
// 相邻采样间隔超过 2*step 视为数据中断（断开连续段），避免缺数据被误判为持续。
func longestAbove(samples []Sample, threshold float64, step time.Duration) time.Duration {
	var best, cur time.Duration
	var runStart, prevT int64
	inRun := false
	gapSec := int64(2 * step / time.Second)
	for _, s := range samples {
		if s.V > threshold {
			switch {
			case !inRun:
				inRun = true
				runStart = s.T
				cur = 0
			case prevT > 0 && s.T-prevT > gapSec:
				if cur > best {
					best = cur
				}
				runStart = s.T
				cur = 0
			default:
				cur = time.Duration(s.T-runStart) * time.Second
			}
		} else {
			if inRun && cur > best {
				best = cur
			}
			inRun = false
			cur = 0
		}
		prevT = s.T
	}
	if inRun && cur > best {
		best = cur
	}
	return best
}

// valueAtAgo 取距「最后采样点 - ago」最近的样本值（容差 2*step）；无合适样本返回 false。
func valueAtAgo(samples []Sample, ago, step time.Duration) (float64, bool) {
	if len(samples) == 0 {
		return 0, false
	}
	target := samples[len(samples)-1].T - int64(ago/time.Second)
	tol := int64(2 * step / time.Second)
	bestIdx := -1
	var bestDiff int64 = 1 << 62
	for i, s := range samples {
		diff := s.T - target
		if diff < 0 {
			diff = -diff
		}
		if diff <= tol && diff < bestDiff {
			bestDiff = diff
			bestIdx = i
		}
	}
	if bestIdx < 0 {
		return 0, false
	}
	return samples[bestIdx].V, true
}

// diskTrendEval 容量趋势评估（快巡 7d / 深巡 30d 共用）
func diskTrendEval(v Values, window string) Outcome {
	d, has := val(v, "deriv")
	if !has {
		return uneval("磁盘历史序列不足（新部署 gauge 需积累数据）")
	}
	if d <= 0 {
		return ok("使用率无增长趋势", ev("deriv_per_s", d, "window", window))
	}
	days, hasDays := val(v, "days")
	if !hasDays {
		return crit("使用率已达/超 100%，无剩余容量", ev("deriv_per_s", d, "window", window))
	}
	e := ev("days_until_full", days, "warn_days", 30, "crit_days", 7, "window", window)
	if days < 7 {
		return crit(fmt.Sprintf("预计 %.1f 天后写满（<7 天），立即扩容/清理", days), e)
	}
	if days < 30 {
		return warn(fmt.Sprintf("预计 %.1f 天后写满（<30 天），规划扩容", days), e)
	}
	return ok(fmt.Sprintf("预计 %.1f 天后写满（≥30 天）", days), e)
}

func init() {
	byKey := make(map[string]*ItemDef, len(Items))
	for i := range Items {
		byKey[Items[i].Key] = &Items[i]
	}

	// ── under_replicated：URP 持续 ≥30min 升 CRIT ─────────────────────────
	if it := byKey["under_replicated"]; it != nil {
		it.DeepQueries = []DeepQuerySpec{
			{Name: "urp_series", PromQL: `sum(kafka_topic_partition_under_replicated_partition{` + base + `})`, RangeWindow: time.Hour, Step: "1m"},
		}
		it.DeepEvaluate = func(v Values, d *DeepData) Outcome {
			out := it.Evaluate(v)
			urp, has := val(v, "urp")
			if !has || urp == 0 {
				return out
			}
			dur := longestAbove(d.Ranges["urp_series"], 0, time.Minute)
			out.Evidence["urp_persist_minutes"] = dur.Minutes()
			if dur >= 30*time.Minute {
				return crit(fmt.Sprintf("未同步分区 %.0f 已持续 %.0f 分钟（≥30min），副本冗余长期不足", urp, dur.Minutes()), out.Evidence)
			}
			out.Reason += fmt.Sprintf("（深巡：持续 %.0f 分钟 <30min）", dur.Minutes())
			return out
		}
	}

	// ── lag_catchup：较 1h 前翻倍且 >5min → 持续恶化升 CRIT ────────────────
	if it := byKey["lag_catchup"]; it != nil {
		it.DeepQueries = []DeepQuerySpec{
			{Name: "lag_series", PromQL: `max(kafka_consumergroup_lag_seconds{` + base + `,consumergroup!~"__.*"})`, RangeWindow: 6 * time.Hour, Step: "5m"},
		}
		it.DeepEvaluate = func(v Values, d *DeepData) Outcome {
			out := it.Evaluate(v)
			sec, has := val(v, "lag_seconds")
			if !has {
				return out
			}
			prev, okPrev := valueAtAgo(d.Ranges["lag_series"], time.Hour, 5*time.Minute)
			if okPrev {
				out.Evidence["lag_1h_ago_seconds"] = prev
				if sec > 300 && sec >= 2*prev {
					return crit(fmt.Sprintf("Lag 持续恶化：1h 前 %.0fs → 当前 %.0fs（翻倍且 >5min），消费端异常", prev, sec), out.Evidence)
				}
			}
			return out
		}
	}

	// ── broker_online：7 天内掉线又恢复的抖动检测 ──────────────────────────
	if it := byKey["broker_online"]; it != nil {
		it.DeepQueries = []DeepQuerySpec{
			{Name: "min_7d", PromQL: `min(min_over_time(kafka_controller_kafkacontroller_activebrokercount{` + base + `}[7d]))`},
		}
		it.DeepEvaluate = func(v Values, d *DeepData) Outcome {
			out := it.Evaluate(v)
			if out.Level != models.InspectionLevelOK {
				return out // 当前已 WARN/CRIT，维持快巡结论（否决语义不变）
			}
			min7d, has := val(d.Instant, "min_7d")
			expected, hasExp := val(v, "expected")
			if !hasExp {
				expected, hasExp = val(v, "expected_now")
			}
			if has && hasExp && min7d < expected {
				out.Evidence["broker_min_7d"] = min7d
				return warn(fmt.Sprintf("当前 broker 齐全，但 7 天内最小在线数 %.0f < 预期 %.0f，周内曾掉线后恢复，排查抖动原因", min7d, expected), out.Evidence)
			}
			return out
		}
	}

	// ── controller_stability：unclean 选举回看 7 天 ────────────────────────
	if it := byKey["controller_stability"]; it != nil {
		it.DeepQueries = []DeepQuerySpec{
			{Name: "unclean_7d", PromQL: `sum(increase(kafka_controller_controllerstats_uncleanleaderelections_total{` + base + `}[7d]))`},
		}
		it.DeepEvaluate = func(v Values, d *DeepData) Outcome {
			unclean, has := val(d.Instant, "unclean_7d")
			queue, has2 := val(v, "queue_ms")
			if !has && !has2 {
				return uneval("JMX Controller 稳定性指标无数据")
			}
			e := ev("unclean_elections_7d", unclean, "event_queue_time_ms", queue, "warn_queue_ms", 5000)
			if unclean > 0 {
				return crit(fmt.Sprintf("7 天内 unclean leader 选举 %.0f 次，存在数据丢失【否决】", unclean), e)
			}
			if queue > 5000 {
				return warn(fmt.Sprintf("Controller 事件队列耗时 %.0fms（>5000ms），元数据操作积压", queue), e)
			}
			return ok("Controller 稳定（7 天无 unclean 选举、队列正常）", e)
		}
	}

	// ── disk_trend：30d 趋势窗口 ──────────────────────────────────────────
	if it := byKey["disk_trend"]; it != nil {
		it.DeepQueries = []DeepQuerySpec{
			{Name: "deriv", PromQL: `max(deriv(kafka_log_dir_usage_ratio{` + base + `}[30d]))`},
			{Name: "days", PromQL: `min(((1 - kafka_log_dir_usage_ratio{` + base + `}) / (deriv(kafka_log_dir_usage_ratio{` + base + `}[30d]) * 86400)) > 0)`},
		}
		it.DeepEvaluate = func(v Values, d *DeepData) Outcome {
			return diskTrendEval(d.Instant, "30d")
		}
	}

	// ── isr_stability：shrink 速率 6h 窗口 ────────────────────────────────
	if it := byKey["isr_stability"]; it != nil {
		it.DeepQueries = []DeepQuerySpec{
			{Name: "shrink_rate", PromQL: `sum(rate(kafka_server_replicamanager_isrshrinks_total{` + base + `}[6h]))`},
		}
		it.DeepEvaluate = func(v Values, d *DeepData) Outcome {
			shrink, has := val(d.Instant, "shrink_rate")
			maxlag, has2 := val(v, "maxlag")
			if !has && !has2 {
				return uneval("JMX ISR 稳定性指标无数据")
			}
			e := ev("shrink_rate_per_s", shrink, "follower_maxlag", maxlag, "window", "6h",
				"warn_shrink", 0.05, "crit_shrink", 0.5, "warn_maxlag", 10000, "crit_maxlag", 100000)
			if shrink > 0.5 || maxlag > 100000 {
				return crit(fmt.Sprintf("ISR 持续收缩不恢复（6h shrink=%.3f/s, maxlag=%.0f）", shrink, maxlag), e)
			}
			if shrink > 0.05 || maxlag > 10000 {
				return warn(fmt.Sprintf("ISR 抖动或副本追赶滞后（6h shrink=%.3f/s, maxlag=%.0f）", shrink, maxlag), e)
			}
			return ok("ISR 稳定（6h 窗口）", e)
		}
	}

	// ── request_errors：1h 平滑窗口 ───────────────────────────────────────
	if it := byKey["request_errors"]; it != nil {
		it.DeepQueries = []DeepQuerySpec{
			{Name: "errors", PromQL: `sum(rate(kafka_network_requestmetrics_errors_total{` + base + `,error!~"NONE"}[1h]))`},
		}
		it.DeepEvaluate = func(v Values, d *DeepData) Outcome {
			_, has := val(v, "present")
			if !has {
				return uneval("JMX 请求错误指标无数据")
			}
			rate, _ := val(d.Instant, "errors")
			e := ev("error_rate_per_s", rate, "window", "1h", "warn", 0.0, "crit", 1.0)
			if rate > 1 {
				return crit(fmt.Sprintf("请求错误率 %.2f/s（1h 均值 >1/s），持续失败", rate), e)
			}
			if rate > 0 {
				return warn(fmt.Sprintf("请求错误率 %.3f/s（1h 均值 >0），存在失败请求", rate), e)
			}
			return ok("无请求错误（1h 窗口）", e)
		}
	}
}
