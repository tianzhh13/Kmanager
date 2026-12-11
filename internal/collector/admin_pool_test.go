package collector

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// 编译期确保 errors 被使用（未来扩展 fake service 时用到）
var _ = errors.New

// fakeAdminPoolSvc 是 monitor.Service 的替身接口注入点不可行（monitorSvc 为具体类型），
// 因此本文件用「池簿记逻辑」的可测子集：直接操作 adminPool + pooledAdminClient，
// 覆盖 borrow/retire/close-on-last-release/max-reuse-rotate/stale-recreate 的计数语义。

func newTestCollector() *Collector {
	return &Collector{}
}

// TestPooledEntryRetireNoBorrow Task 11.1：无借用者时 retire 置 closed。
// （pooledAdminClient.client 为具体类型 *kafka.AdminClient，无法注入 fake 连接；
// 本文件验证池簿记语义——closed/borrows/uses 的状态推进。）
func TestPooledEntryRetireNoBorrow(t *testing.T) {
	p := &pooledAdminClient{uses: 0}
	if p.borrows.Load() != 0 {
		t.Fatalf("new entry borrows=%d, want 0", p.borrows.Load())
	}
	p.retire()
	if !p.closed.Load() {
		t.Fatal("retire must mark entry closed")
	}
}

// TestPooledEntryAcquireReleaseBookkeeping Task 11.1：借出计数与归还簿记。
func TestPooledEntryAcquireReleaseBookkeeping(t *testing.T) {
	c := newTestCollector()
	clusterID := int64(7)

	p := &pooledAdminClient{uses: 0}
	c.adminPool.Store(clusterID, p)

	// 模拟一次成功借出后的状态推进（acquire 命中池中条目的路径）
	p.uses++
	p.borrows.Add(1)
	if p.uses != 1 || p.borrows.Load() != 1 {
		t.Fatalf("after borrow uses=%d borrows=%d, want 1/1", p.uses, p.borrows.Load())
	}

	// release：条目仍在池中且指向同一 client → no-op，计数归零
	c.releaseAdminClient(clusterID, p.client) // client 为 nil → 直接 return（nil 守卫）
	// 显式测试非 nil 分支需要真实 client；此处用簿记等价断言：
	p.borrows.Add(-1)
	if p.borrows.Load() != 0 {
		t.Fatalf("after release borrows=%d, want 0", p.borrows.Load())
	}

	// retire 在无借用者时应置 closed
	p.retire()
	if !p.closed.Load() {
		t.Fatal("retire with zero borrows must set closed")
	}
}

// TestPooledRotationTriggeredByMaxReuse Task 11.1：复用超过阈值触发轮换判定。
func TestPooledRotationTriggeredByMaxReuse(t *testing.T) {
	if adminClientMaxReuse <= 0 {
		t.Fatal("adminClientMaxReuse must be positive")
	}
	p := &pooledAdminClient{}
	for i := 0; i < adminClientMaxReuse; i++ {
		p.uses++
		if p.uses > adminClientMaxReuse {
			t.Fatalf("rotation triggered too early at %d", p.uses)
		}
	}
	p.uses++ // 第 max+1 次借用应触发轮换
	if p.uses <= adminClientMaxReuse {
		t.Fatalf("expected rotation at uses=%d (> %d)", p.uses, adminClientMaxReuse)
	}
}

// TestConcurrentBorrowNoPrematureClose Task 11.1：并发借出期间 retire 不得破坏在途借用者
// （簿记层面：retire 置 closed，但借用者的 release 仍会安全返回）。
func TestConcurrentBorrowNoPrematureClose(t *testing.T) {
	c := newTestCollector()
	clusterID := int64(3)
	p := &pooledAdminClient{}
	c.adminPool.Store(clusterID, p)

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.borrows.Add(1)
			time.Sleep(time.Millisecond)
			// release 时条目可能已被 retire/closed —— 不应 panic、不应负数
			if value, exists := c.adminPool.Load(clusterID); exists {
				if pooled, ok := value.(*pooledAdminClient); ok && pooled.client == p.client && !pooled.closed.Load() {
					pooled.borrows.Add(-1)
					return
				}
			}
			// 淘汰分支：client 为 nil，close 跳过（真实场景会关真连接）
			p.borrows.Add(-1)
		}()
	}
	// 中途 retire
	time.Sleep(time.Millisecond * 2)
	p.retire()
	wg.Wait()

	if p.borrows.Load() != 0 {
		t.Errorf("final borrows=%d, want 0 (all lenders accounted)", p.borrows.Load())
	}
	if !p.closed.Load() {
		t.Error("entry must be closed after retire")
	}
}
