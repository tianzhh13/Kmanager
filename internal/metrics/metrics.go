// Package metrics 平台自观测指标（monitor-optimization Task 12 / design §6 D6，REQ-E1/E2）。
//
// 轻量进程内指标注册表：Counter / Gauge / Histogram + Prometheus 文本渲染。
// 边界承诺：纯进程内计数与渲染，不做 push/拉取调度；无新增第三方依赖。
package metrics

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

// ── 标签序列 ────────────────────────────────────────────────────────────────

// labelKey 将标签 map 规范化为稳定字符串（按 key 排序，值转义），保证并发安全下序列可寻址。
func labelKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteByte('=')
		b.WriteString(escapeLabelValue(labels[k]))
	}
	return b.String()
}

func escapeLabelValue(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	v = strings.ReplaceAll(v, `"`, `\"`)
	return v
}

func renderLabels(base string, labels map[string]string) string {
	if len(labels) == 0 {
		return base
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(base)
	b.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteString(`="`)
		b.WriteString(escapeLabelValue(labels[k]))
		b.WriteByte('"')
	}
	b.WriteByte('}')
	return b.String()
}

// ── Counter ─────────────────────────────────────────────────────────────────

// Counter 单调递增计数器（并发安全）。
type Counter struct {
	name   string
	help   string
	seqMu  sync.RWMutex
	seqs   map[string]*counterSeq
	labels map[string]string // 基础标签（创建时固定）
}

type counterSeq struct {
	labels map[string]string
	val    atomic.Uint64 // float64 bits
}

// NewCounter 创建计数器并注册到 DefaultRegistry。
func NewCounter(name, help string, constLabels map[string]string) *Counter {
	c := &Counter{
		name:   name,
		help:   help,
		seqs:   make(map[string]*counterSeq),
		labels: copyLabels(constLabels),
	}
	Default().register(c)
	return c
}

// Inc 计数 +1（空标签序列）。
func (c *Counter) Inc() { c.Add(1) }

// Add 增加非负增量（负值忽略）。
func (c *Counter) Add(v float64) {
	if v < 0 || math.IsNaN(v) {
		return
	}
	c.With(nil).Add(v)
}

// With 返回带附加标签的序列累加器。
func (c *Counter) With(labels map[string]string) *CounterHandle {
	merged := mergeLabels(c.labels, labels)
	key := labelKey(merged)
	c.seqMu.RLock()
	seq, ok := c.seqs[key]
	c.seqMu.RUnlock()
	if !ok {
		c.seqMu.Lock()
		if seq, ok = c.seqs[key]; !ok {
			seq = &counterSeq{labels: merged}
			c.seqs[key] = seq
		}
		c.seqMu.Unlock()
	}
	return &CounterHandle{seq: seq}
}

// CounterHandle 单条计数器序列的句柄。
type CounterHandle struct{ seq *counterSeq }

// Add 增加非负增量（原子 CAS，支持浮点）。
func (h *CounterHandle) Add(v float64) {
	if v < 0 || math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	for {
		old := h.seq.val.Load()
		next := math.Float64bits(math.Float64frombits(old) + v)
		if h.seq.val.CompareAndSwap(old, next) {
			return
		}
	}
}

// Value 读取当前值。
func (h *CounterHandle) Value() float64 { return math.Float64frombits(h.seq.val.Load()) }

// WriteTo 输出该指标全部序列。
func (c *Counter) WriteTo(b *strings.Builder) {
	c.writeHeader(b, "counter")
	c.seqMu.RLock()
	defer c.seqMu.RUnlock()
	for _, id := range sortedSeqIDs(c.seqs, func(s *counterSeq) string { return labelKey(s.labels) }) {
		seq := c.seqs[id]
		fmt.Fprintf(b, "%s %s\n", renderLabels(c.name, seq.labels), formatFloat(math.Float64frombits(seq.val.Load())))
	}
}

// ── Gauge ───────────────────────────────────────────────────────────────────

// Gauge 可增可减的瞬时值。
type Gauge struct {
	name   string
	help   string
	seqMu  sync.RWMutex
	seqs   map[string]*gaugeSeq
	labels map[string]string
}

type gaugeSeq struct {
	labels map[string]string
	val    atomic.Uint64
}

// NewGauge 创建仪表并注册到 DefaultRegistry。
func NewGauge(name, help string, constLabels map[string]string) *Gauge {
	g := &Gauge{
		name:   name,
		help:   help,
		seqs:   make(map[string]*gaugeSeq),
		labels: copyLabels(constLabels),
	}
	Default().register(g)
	return g
}

// With 返回带附加标签的序列句柄。
func (g *Gauge) With(labels map[string]string) *GaugeHandle {
	merged := mergeLabels(g.labels, labels)
	key := labelKey(merged)
	g.seqMu.RLock()
	seq, ok := g.seqs[key]
	g.seqMu.RUnlock()
	if !ok {
		g.seqMu.Lock()
		if seq, ok = g.seqs[key]; !ok {
			seq = &gaugeSeq{labels: merged}
			g.seqs[key] = seq
		}
		g.seqMu.Unlock()
	}
	return &GaugeHandle{seq: seq}
}

// Set 设置空标签序列的值。
func (g *Gauge) Set(v float64) { g.With(nil).Set(v) }

// GaugeHandle 单条仪表序列的句柄。
type GaugeHandle struct{ seq *gaugeSeq }

// Set 覆盖当前值。
func (h *GaugeHandle) Set(v float64) {
	if math.IsNaN(v) {
		return
	}
	h.seq.val.Store(math.Float64bits(v))
}

// Add 增减任意增量。
func (h *GaugeHandle) Add(v float64) {
	for {
		old := h.seq.val.Load()
		next := math.Float64bits(math.Float64frombits(old) + v)
		if h.seq.val.CompareAndSwap(old, next) {
			return
		}
	}
}

// Value 读取当前值。
func (h *GaugeHandle) Value() float64 { return math.Float64frombits(h.seq.val.Load()) }

// WriteTo 输出该指标全部序列。
func (g *Gauge) WriteTo(b *strings.Builder) {
	g.writeHeader(b, "gauge")
	g.seqMu.RLock()
	defer g.seqMu.RUnlock()
	for _, id := range sortedSeqIDs(g.seqs, func(s *gaugeSeq) string { return labelKey(s.labels) }) {
		seq := g.seqs[id]
		fmt.Fprintf(b, "%s %s\n", renderLabels(g.name, seq.labels), formatFloat(math.Float64frombits(seq.val.Load())))
	}
}

// ── Histogram ───────────────────────────────────────────────────────────────

// Histogram 简化直方图：固定桶 + sum/count（REQ-E1 请求耗时分布）。
type Histogram struct {
	name   string
	help   string
	buckets []float64 // 升序上界

	seqMu  sync.RWMutex
	seqs   map[string]*histogramSeq
	labels map[string]string
}

type histogramSeq struct {
	labels  map[string]string
	counts  []atomic.Uint64 // 与 buckets 对齐
	sum     atomic.Uint64
	total   atomic.Uint64
}

// NewHistogram 创建直方图并注册。buckets 自动去重排序。
func NewHistogram(name, help string, buckets []float64, constLabels map[string]string) *Histogram {
	sorted := dedupSorted(buckets)
	h := &Histogram{
		name:    name,
		help:    help,
		buckets: sorted,
		seqs:    make(map[string]*histogramSeq),
		labels:  copyLabels(constLabels),
	}
	Default().register(h)
	return h
}

// With 返回带附加标签的观测句柄。
func (h *Histogram) With(labels map[string]string) *HistogramHandle {
	merged := mergeLabels(h.labels, labels)
	key := labelKey(merged)
	h.seqMu.RLock()
	seq, ok := h.seqs[key]
	h.seqMu.RUnlock()
	if !ok {
		h.seqMu.Lock()
		if seq, ok = h.seqs[key]; !ok {
			seq = &histogramSeq{labels: merged, counts: make([]atomic.Uint64, len(h.buckets))}
			h.seqs[key] = seq
		}
		h.seqMu.Unlock()
	}
	return &HistogramHandle{h: h, seq: seq}
}

// Observe 记录一次观测（空标签序列）。
func (h *Histogram) Observe(v float64) { h.With(nil).Observe(v) }

// HistogramHandle 单条直方图序列的句柄。
type HistogramHandle struct {
	h   *Histogram
	seq *histogramSeq
}

// Observe 将样本计入最小上界桶（超出最大桶则仅进 sum/count）。
func (hh *HistogramHandle) Observe(v float64) {
	if math.IsNaN(v) {
		return
	}
	hh.seq.total.Add(1)
	addFloat(&hh.seq.sum, v)
	for i, b := range hh.h.buckets {
		if v <= b {
			hh.seq.counts[i].Add(1)
			break
		}
	}
}

// WriteTo 输出 _bucket/_sum/_count 三族。
func (h *Histogram) WriteTo(b *strings.Builder) {
	h.writeHeader(b, "histogram")
	h.seqMu.RLock()
	defer h.seqMu.RUnlock()
	for _, id := range sortedSeqIDs(h.seqs, func(s *histogramSeq) string { return labelKey(s.labels) }) {
		seq := h.seqs[id]
		var cumulative uint64
		for i, bound := range h.buckets {
			cumulative += seq.counts[i].Load()
			lbl := copyLabels(seq.labels)
			lbl["le"] = formatFloat(bound)
			fmt.Fprintf(b, "%s_bucket%s %d\n", h.name, renderLabelBraces(lbl), cumulative)
		}
		lblInf := copyLabels(seq.labels)
		lblInf["le"] = "+Inf"
		total := seq.total.Load()
		fmt.Fprintf(b, "%s_bucket%s %d\n", h.name, renderLabelBraces(lblInf), total)
		fmt.Fprintf(b, "%s_sum%s %s\n", h.name, renderLabelBraces(seq.labels), formatFloat(math.Float64frombits(seq.sum.Load())))
		fmt.Fprintf(b, "%s_count%s %d\n", h.name, renderLabelBraces(seq.labels), total)
	}
}

// renderLabelBraces 输出 "{k=\"v\",...}"；无标签时返回空串。
func renderLabelBraces(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	return renderLabels("", labels)
}

func addFloat(target *atomic.Uint64, v float64) {
	for {
		old := target.Load()
		next := math.Float64bits(math.Float64frombits(old) + v)
		if target.CompareAndSwap(old, next) {
			return
		}
	}
}

// ── Registry ────────────────────────────────────────────────────────────────

// Collector 可渲染为 Prometheus 文本的指标。
type Collector interface {
	WriteTo(b *strings.Builder)
}

// RenderPrometheus 渲染全局注册表为标准 Prometheus 文本 exposition。
func RenderPrometheus() string { return Default().Gather() }

// Registry 指标集合（线程安全，按注册顺序渲染）。
type Registry struct {
	mu         sync.RWMutex
	collectors []Collector
}

var defaultRegistry = &Registry{}

// Default 返回全局注册表。
func Default() *Registry { return defaultRegistry }

// NewRegistry 创建独立注册表（测试用）。
func NewRegistry() *Registry { return &Registry{} }

func (r *Registry) register(c Collector) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.collectors = append(r.collectors, c)
}

// ensureRegistered 幂等地把指标补注册进表（Reset 后恢复内置指标；按指针判重）。
func (r *Registry) ensureRegistered(cs ...Collector) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, c := range cs {
		var dup bool
		for _, existing := range r.collectors {
			if existing == c {
				dup = true
				break
			}
		}
		if !dup {
			r.collectors = append(r.collectors, c)
		}
	}
}

// Gather 按注册顺序收集全部已注册指标的输出文本。
func (r *Registry) Gather() string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var b strings.Builder
	for _, c := range r.collectors {
		c.WriteTo(&b)
	}
	return b.String()
}

// Reset 清空注册表（仅测试使用）。
func (r *Registry) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.collectors = nil
}

// ── 内部工具 ─────────────────────────────────────────────────────────────────

func (c *Counter) writeHeader(b *strings.Builder, typ string)    { writeMeta(b, c.name, c.help, typ) }
func (g *Gauge) writeHeader(b *strings.Builder, typ string)      { writeMeta(b, g.name, g.help, typ) }
func (h *Histogram) writeHeader(b *strings.Builder, typ string)  { writeMeta(b, h.name, h.help, typ) }

func writeMeta(b *strings.Builder, name, help, typ string) {
	if help != "" {
		fmt.Fprintf(b, "# HELP %s %s\n", name, strings.ReplaceAll(help, "\n", " "))
	}
	fmt.Fprintf(b, "# TYPE %s %s\n", name, typ)
}

func copyLabels(src map[string]string) map[string]string {
	dst := make(map[string]string, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func mergeLabels(base, extra map[string]string) map[string]string {
	out := make(map[string]string, len(base)+len(extra))
	for k, v := range base {
		out[k] = v
	}
	for k, v := range extra {
		out[k] = v
	}
	return out
}

func dedupSorted(in []float64) []float64 {
	set := make(map[float64]struct{}, len(in))
	out := make([]float64, 0, len(in))
	for _, v := range in {
		if _, dup := set[v]; !dup && v > 0 {
			set[v] = struct{}{}
			out = append(out, v)
		}
	}
	sort.Float64s(out)
	return out
}

func sortedSeqIDs[T any](seqs map[string]T, keyOf func(T) string) []string {
	ids := make([]string, 0, len(seqs))
	for k := range seqs {
		ids = append(ids, k)
	}
	sort.Strings(ids)
	return ids
}

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case math.IsInf(v, -1):
		return "-Inf"
	case math.IsNaN(v):
		return "NaN"
	case v == math.Trunc(v) && math.Abs(v) < 1e15:
		return strconv.FormatInt(int64(v), 10)
	default:
		return strconv.FormatFloat(v, 'g', -1, 64)
	}
}
