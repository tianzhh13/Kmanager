package audit

// capture.go —— 变更前后值捕获（2026-12-21 审计增强）
//
// 机制：审计中间件在 c.Next() 前向请求上下文注入 *ChangeCapture；
// 业务 service 在执行变更前后调用 SetBefore/SetAfter 写入快照；
// 中间件在请求完成后读取并落入审计 details.before / details.after。
// service 无需感知 gin，仅依赖 context.Context；未注入时 Set* 静默无操作。

import (
	"context"
	"sync"
)

type changeCaptureKey struct{}

// ChangeCapture 单次请求的变更快照容器
type ChangeCapture struct {
	mu     sync.Mutex
	before interface{}
	after  interface{}
}

// WithChangeCapture 向上下文注入捕获容器（中间件调用）
func WithChangeCapture(ctx context.Context) context.Context {
	return context.WithValue(ctx, changeCaptureKey{}, &ChangeCapture{})
}

func captureFrom(ctx context.Context) *ChangeCapture {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(changeCaptureKey{}).(*ChangeCapture)
	return c
}

// SetBefore 记录变更前快照（业务 service 调用；敏感字段须先脱敏）
func SetBefore(ctx context.Context, v interface{}) {
	if c := captureFrom(ctx); c != nil {
		c.mu.Lock()
		c.before = v
		c.mu.Unlock()
	}
}

// SetAfter 记录变更后快照
func SetAfter(ctx context.Context, v interface{}) {
	if c := captureFrom(ctx); c != nil {
		c.mu.Lock()
		c.after = v
		c.mu.Unlock()
	}
}

// GetChangeCapture 读取快照（中间件调用）；未设置任何值时 ok=false
func GetChangeCapture(ctx context.Context) (before, after interface{}, ok bool) {
	c := captureFrom(ctx)
	if c == nil {
		return nil, nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.before == nil && c.after == nil {
		return nil, nil, false
	}
	return c.before, c.after, true
}
