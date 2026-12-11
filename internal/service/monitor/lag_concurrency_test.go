package monitor

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestRunBoundedConcurrencyCap Task 11.2（design D8/REQ-F2）：
// runBounded 并发上限——count 远大于 limit 时，实际最大并发 ≤ limit，且全部任务执行完毕。
func TestRunBoundedConcurrencyCap(t *testing.T) {
	const limit = 4
	const count = 40

	var mu sync.Mutex
	cur, maxSeen := 0, 0
	done := make(map[int]bool)

	maxInFlight := runBounded(context.Background(), limit, count, func(i int) {
		mu.Lock()
		cur++
		if cur > maxSeen {
			maxSeen = cur
		}
		mu.Unlock()

		time.Sleep(5 * time.Millisecond) // 制造重叠窗口

		mu.Lock()
		cur--
		done[i] = true
		mu.Unlock()
	})

	if maxInFlight > limit {
		t.Errorf("runBounded 超出并发上限: max=%d, want <=%d", maxInFlight, limit)
	}
	if len(done) != count {
		t.Errorf("任务未全部执行: done=%d, want=%d", len(done), count)
	}
	// 并发确实生效过（非纯串行）
	if maxSeen < 2 && count > limit {
		t.Logf("warning: observed concurrency stayed at %d (timing-dependent)", maxSeen)
	}
}

// TestRunBoundedCtxCancel Task 11.2：ctx 取消后不再派发剩余任务。
func TestRunBoundedCtxCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	started := 0
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	runBounded(ctx, 1, 1000, func(i int) {
		mu.Lock()
		started++
		mu.Unlock()
		time.Sleep(10 * time.Millisecond)
	})
	mu.Lock()
	defer mu.Unlock()
	if started >= 1000 {
		t.Errorf("ctx 取消后仍派发了全部任务: started=%d", started)
	}
}
