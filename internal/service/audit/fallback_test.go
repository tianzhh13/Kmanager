package audit

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"kafka-management-platform/internal/models"
	"kafka-management-platform/internal/repository"
)

// fbRepo 兜底测试桩：只实现 Create，其余方法不会被调用
type fbRepo struct {
	repository.AuditLogRepository
	created []*models.AuditLog
	failN   int // 前 N 次 Create 失败
}

func (r *fbRepo) Create(_ context.Context, log *models.AuditLog) error {
	if r.failN > 0 {
		r.failN--
		return errors.New("db down")
	}
	r.created = append(r.created, log)
	return nil
}

func validReq(action string) *LogRequest {
	return &LogRequest{
		UserID: 1, Username: "boss", Action: action,
		ResourceType: "cluster", ResourceID: "1",
		Details: map[string]interface{}{"k": "v"},
		Status:  "success",
	}
}

// 兜底写入 → 回放补录 → 文件清空
func TestFallbackWriteAndReplay(t *testing.T) {
	repo := &fbRepo{}
	svc := NewService(repo)
	path := filepath.Join(t.TempDir(), "audit_fallback.jsonl")
	svc.EnableFallback(path)

	if err := svc.WriteFallback(validReq("delete_topic")); err != nil {
		t.Fatalf("write fallback: %v", err)
	}
	if err := svc.WriteFallback(validReq("delete_acl")); err != nil {
		t.Fatalf("write fallback 2: %v", err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("fallback file should exist: %v", err)
	}

	n, err := svc.ReplayFallback(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("replay = %d, %v; want 2, nil", n, err)
	}
	if len(repo.created) != 2 {
		t.Fatalf("expected 2 inserted, got %d", len(repo.created))
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("fallback file should be removed after full replay")
	}
	// 空回放
	if n, err := svc.ReplayFallback(context.Background()); n != 0 || err != nil {
		t.Fatalf("empty replay = %d, %v", n, err)
	}
}

// 部分失败：失败行保留，成功行不重复
func TestFallbackReplayPartialFailure(t *testing.T) {
	repo := &fbRepo{failN: 1}
	svc := NewService(repo)
	path := filepath.Join(t.TempDir(), "fb.jsonl")
	svc.EnableFallback(path)
	_ = svc.WriteFallback(validReq("a1"))
	_ = svc.WriteFallback(validReq("a2"))

	n, err := svc.ReplayFallback(context.Background())
	if err != nil || n != 1 {
		t.Fatalf("partial replay = %d, %v; want 1, nil", n, err)
	}
	data, _ := os.ReadFile(path)
	if len(data) == 0 {
		t.Fatal("failed line should be retained")
	}
	// 第二次回放（DB 恢复）补录剩余
	n2, err := svc.ReplayFallback(context.Background())
	if err != nil || n2 != 1 {
		t.Fatalf("second replay = %d, %v; want 1, nil", n2, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("file should be removed after all replayed")
	}
}

// 未启用兜底：WriteFallback 返回 ErrFallbackDisabled；Log DB 失败不 panic
func TestFallbackDisabled(t *testing.T) {
	svc := NewService(&fbRepo{})
	if err := svc.WriteFallback(validReq("x")); !errors.Is(err, ErrFallbackDisabled) {
		t.Fatalf("expected ErrFallbackDisabled, got %v", err)
	}
	if n, err := svc.ReplayFallback(context.Background()); n != 0 || err != nil {
		t.Fatalf("disabled replay = %d, %v", n, err)
	}
}

// Log DB 写失败 → 自动兜底落盘（丢失点 2）
func TestLogDBFailureFallsBack(t *testing.T) {
	repo := &fbRepo{failN: 1}
	svc := NewService(repo)
	path := filepath.Join(t.TempDir(), "fb.jsonl")
	svc.EnableFallback(path)

	err := svc.Log(context.Background(), validReq("delete_topic"))
	if err == nil {
		t.Fatal("expected db error")
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("DB failure should spool to fallback: %v", err)
	}
	// 回放补录成功
	repo.failN = 0
	if n, err := svc.ReplayFallback(context.Background()); n != 1 || err != nil {
		t.Fatalf("replay after recovery = %d, %v", n, err)
	}
}

// 变更捕获：注入 → SetBefore/SetAfter → 读取；未注入时静默无操作
func TestChangeCapture(t *testing.T) {
	ctx := WithChangeCapture(context.Background())
	SetBefore(ctx, map[string]int{"partitions": 3})
	SetAfter(ctx, map[string]bool{"deleted": true})
	b, a, ok := GetChangeCapture(ctx)
	if !ok || b == nil || a == nil {
		t.Fatalf("capture should exist: %v %v %v", b, a, ok)
	}
	// 未注入的 context：Set 无操作，Get ok=false
	plain := context.Background()
	SetBefore(plain, "x")
	if _, _, ok := GetChangeCapture(plain); ok {
		t.Fatal("plain ctx should have no capture")
	}
	// 注入但未设置：ok=false
	empty := WithChangeCapture(context.Background())
	if _, _, ok := GetChangeCapture(empty); ok {
		t.Fatal("unset capture should ok=false")
	}
}
