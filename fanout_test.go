package fanout

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func ints(n int) []int {
	items := make([]int, n)
	for i := range items {
		items[i] = i
	}
	return items
}

// TestMapOrder 结果必须按输入顺序产出, 与完成顺序无关
func TestMapOrder(t *testing.T) {
	const n = 100
	// 后面的先睡短一点, 让完成顺序和输入顺序相反
	saw := make([]int, 0, n)
	for v, err := range Map(t.Context(), ints(n), 8, func(_ context.Context, i int, _ int) (int, error) {
		time.Sleep(time.Duration(n-i) * 20 * time.Microsecond)
		return i, nil
	}) {
		if err != nil {
			t.Fatal(err)
		}
		saw = append(saw, v)
	}

	if len(saw) != n {
		t.Fatalf("产出 %d 项, want %d", len(saw), n)
	}
	for i, v := range saw {
		if v != i {
			t.Fatalf("第 %d 项是 %d, 顺序乱了", i, v)
		}
	}
}

// TestMapConcurrency 并发数不超过 threads, 并且真的用满了
func TestMapConcurrency(t *testing.T) {
	const (
		n       = 64
		threads = 6
	)
	var running, maxRunning atomic.Int64

	for range Map(t.Context(), ints(n), threads, func(_ context.Context, i int, _ int) (int, error) {
		cur := running.Add(1)
		for {
			old := maxRunning.Load()
			if cur <= old || maxRunning.CompareAndSwap(old, cur) {
				break
			}
		}
		time.Sleep(time.Millisecond)
		running.Add(-1)
		return i, nil
	}) {
	}

	if got := maxRunning.Load(); got > threads {
		t.Errorf("最大并发 %d, 超过 threads=%d", got, threads)
	}
	if got := maxRunning.Load(); got < threads {
		t.Errorf("最大并发只有 %d, 没跑满 threads=%d", got, threads)
	}
}

// TestMapOutstandingBounded 已派发未交付的项不能超过 threads, 否则 results 会一直堆积
func TestMapOutstandingBounded(t *testing.T) {
	const (
		n       = 200
		threads = 4
	)
	var started atomic.Int64

	for v, err := range Map(t.Context(), ints(n), threads, func(_ context.Context, i int, _ int) (int, error) {
		started.Add(1)
		// 第 0 项特别慢, 专门制造乱序完成
		if i == 0 {
			time.Sleep(50 * time.Millisecond)
		} else {
			time.Sleep(time.Millisecond)
		}
		return i, nil
	}) {
		if err != nil {
			t.Fatal(err)
		}
		if out := started.Load() - int64(v) - 1; out > threads {
			t.Fatalf("交付第 %d 项时已启动未交付 %d 项, 超过 threads=%d", v, out, threads)
		}
	}
}

// TestMapCanceledBefore ctx 开始前就取消, 也必须恰好产出 n 项且不阻塞
func TestMapCanceledBefore(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	const n = 20
	got := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range Map(ctx, ints(n), 4, func(_ context.Context, i int, _ int) (int, error) {
			return i, nil
		}) {
			got++
		}
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("ctx 已取消, Map 阻塞了")
	}
	if got != n {
		t.Errorf("产出 %d 项, want %d", got, n)
	}
}

// TestMapCancelMidway 中途取消也要恰好产出 n 项
func TestMapCancelMidway(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const n = 30
	got, errCount := 0, 0
	for _, err := range Map(ctx, ints(n), 4, func(ctx context.Context, i int, _ int) (int, error) {
		if i >= 3 {
			<-ctx.Done()
			return 0, ctx.Err()
		}
		return i, nil
	}) {
		got++
		if err != nil {
			errCount++
		}
		if got == 3 {
			cancel()
		}
	}

	if got != n {
		t.Errorf("产出 %d 项, want %d", got, n)
	}
	if errCount == 0 {
		t.Error("取消之后应该有项带错误产出, 否则调用方看不出结果不全")
	}
}

// TestMapBreak 提前 break 必须取消在飞任务, 并在返回前等它们收尾
func TestMapBreak(t *testing.T) {
	const n = 50
	var (
		mu       sync.Mutex
		active   int
		canceled int
		signaled bool
	)
	entered := make(chan struct{})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range Map(t.Context(), ints(n), 4, func(ctx context.Context, i int, _ int) (int, error) {
			mu.Lock()
			active++
			if i > 0 && !signaled {
				signaled = true
				close(entered)
			}
			mu.Unlock()
			defer func() {
				mu.Lock()
				active--
				mu.Unlock()
			}()

			// 第 0 项立刻完成, 让消费端拿得到第一项;
			// 其余项挂住等 cancel, 不设超时, 免得靠时钟掩盖问题
			if i == 0 {
				return i, nil
			}
			<-ctx.Done()
			mu.Lock()
			canceled++
			mu.Unlock()
			return i, ctx.Err()
		}) {
			// 先确认确实有任务进了 fn, break 才有东西可取消
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Error("没有任务进 fn, 测不了取消")
			}
			break
		}
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("break 之后 Map 没返回, 在飞的任务没被取消")
	}

	mu.Lock()
	defer mu.Unlock()
	if canceled == 0 {
		t.Error("break 之后在飞的任务没收到取消, 内部没有 cancel")
	}
	if active != 0 {
		t.Errorf("break 之后还有 %d 个任务在跑, Map 没有等它收尾", active)
	}
}

// TestMapPanic fn panic 要变成该项的错误, 不能终止进程也不能吞掉
func TestMapPanic(t *testing.T) {
	const n = 10
	const boom = 3

	// panic 的项 fn 没返回, 所以 R 是零值, 只能靠位置认项
	at := 0
	for _, err := range Map(t.Context(), ints(n), 4, func(_ context.Context, i int, _ int) (int, error) {
		if i == boom {
			panic("炸了")
		}
		return i, nil
	}) {
		if at == boom {
			var pe *PanicError
			if !errors.As(err, &pe) {
				t.Fatalf("第 %d 项 err = %v, want *PanicError", at, err)
			}
			if len(pe.Stack) == 0 {
				t.Error("PanicError 没带栈")
			}
		} else if err != nil {
			t.Fatalf("第 %d 项意外错误: %v", at, err)
		}
		at++
	}
	if at != n {
		t.Errorf("产出 %d 项, want %d", at, n)
	}
}

// TestMapError 单项错误不能影响其他项, 结果数量也不变
func TestMapError(t *testing.T) {
	const n = 12
	bad := errors.New("坏了")
	errCount := 0
	got := 0

	for v, err := range Map(t.Context(), ints(n), 3, func(_ context.Context, i int, _ int) (int, error) {
		if i%4 == 0 {
			return i, bad
		}
		return i, nil
	}) {
		got++
		if v%4 == 0 {
			if !errors.Is(err, bad) {
				t.Errorf("第 %d 项 err = %v, want %v", v, err, bad)
			}
			errCount++
		} else if err != nil {
			t.Errorf("第 %d 项意外错误: %v", v, err)
		}
	}
	if got != n {
		t.Errorf("产出 %d 项, want %d", got, n)
	}
	if errCount != 3 {
		t.Errorf("错误项 %d 个, want 3", errCount)
	}
}

// TestMapThreadsClamp threads 非正数按 1, 超过任务数按任务数
func TestMapThreadsClamp(t *testing.T) {
	const n = 5
	for _, threads := range []int{-1, 0, 1, n, n + 100} {
		got := 0
		for v, err := range Map(t.Context(), ints(n), threads, func(_ context.Context, i int, _ int) (int, error) {
			return i, nil
		}) {
			if err != nil {
				t.Fatalf("threads=%d: %v", threads, err)
			}
			if v != got {
				t.Fatalf("threads=%d: 第 %d 项是 %d, 顺序乱了", threads, got, v)
			}
			got++
		}
		if got != n {
			t.Errorf("threads=%d: 产出 %d 项, want %d", threads, got, n)
		}
	}
}

func TestMapEmpty(t *testing.T) {
	called := false
	for range Map(t.Context(), nil, 4, func(_ context.Context, _ int, _ int) (int, error) {
		called = true
		return 0, nil
	}) {
		t.Error("空输入不该产出任何结果")
	}
	if called {
		t.Error("空输入不该调用 fn")
	}
}
