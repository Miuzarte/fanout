package fanout

import (
	"context"
	"fmt"
	"iter"
	"runtime/debug"
	"sync"
)

// PanicError fn panic 时 [Map] 迭代出的错误
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string {
	return fmt.Sprintf("panic: %v", e.Value)
}

// Map 并发处理 items, 按输入顺序迭代结果
//
// threads <= 0 时按 1 处理, 大于 len(items) 时按 len(items) 处理.
//
// 保证:
//   - 恰好迭代出 len(items) 个结果, 顺序与 items 一致, 与 threads 无关
//   - ctx 取消后消费端不会阻塞: 已经拿到的项迭代出真实结果, 其余以 ctx.Err() 迭代出
//   - 消费端提前 break 时内部会 cancel, 返回前等待进行中的任务结束, 清空 goroutine
//   - fn panic 不会终止进程, 转成对应的 [PanicError]
//
// fn 需要响应 ctx 以保证可以被取消
func Map[T, R any](
	ctx context.Context,
	items []T,
	threads int,
	fn func(ctx context.Context, i int, item T) (R, error),
) iter.Seq2[R, error] {
	return func(yield func(R, error) bool) {
		n := len(items)
		if n == 0 {
			return
		}
		threads = max(threads, 1)
		threads = min(threads, n)

		ctx, cancel := context.WithCancel(ctx)
		var wg sync.WaitGroup
		defer wg.Wait()
		defer cancel()

		var (
			results = make([]R, n)
			errs    = make([]error, n)
			ready   = make([]bool, n)
			done    = make(chan int, threads)
			idx     = make(chan int)
			window  = make(chan struct{}, threads)
		)

		for range threads {
			wg.Go(func() {
				for i := range idx {
					results[i], errs[i] = call(ctx, i, items[i], fn)
					select {
					case done <- i:
					case <-ctx.Done():
						return
					}
				}
			})
		}

		wg.Go(func() {
			defer close(idx)
			for i := range items {
				select {
				case window <- struct{}{}:
				case <-ctx.Done():
					return
				}
				select {
				case idx <- i:
				case <-ctx.Done():
					return
				}
			}
		})

		for next := 0; next < n; next++ {
			for !ready[next] {
				select {
				case i := <-done:
					ready[i] = true
				case <-ctx.Done():
					// 自己 cancel 会把 ctx.Err() 变成 Canceled,
					// 先把真正的原因取出来
					e := ctx.Err()
					cancel()
					wg.Wait() // 等 worker 结束, 之后 results/errs 不会再被写
					for ; next < n; next++ {
						if !ready[next] {
							if !yield(results[next], e) {
								return
							}
							continue
						}
						if !yield(results[next], errs[next]) {
							return
						}
					}
					return
				}
			}
			if !yield(results[next], errs[next]) {
				return
			}
			<-window
		}
	}
}

func call[T, R any](
	ctx context.Context,
	i int,
	item T,
	fn func(ctx context.Context, i int, item T) (R, error),
) (r R, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = &PanicError{Value: p, Stack: debug.Stack()}
		}
	}()
	return fn(ctx, i, item)
}
