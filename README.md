# fanout

有界并发的**有序** fan-out, 给漫画下载这类「N 个任务, 结果必须按原顺序交付」的场景用.

不需要全局协程池: 并发数由每个库各自决定, 互不影响.

```go
for img, err := range fanout.Map(ctx, items, threads, func(ctx context.Context, i int, it Item) (Image, error) {
    // 下载第 i 项
}) {
    // 顺序与 items 一致
}
```

## 保证

- **恰好产出 `len(items)` 个结果**, 顺序与 `items` 一致, 与实际完成顺序、`threads` 多少无关
- **峰值内存只与 `threads` 有关**: 同时在飞的任务数与「已派发但还没交付」的项数都不超过 `threads`, 与任务总数无关
- **ctx 取消后消费端不会阻塞**: 已经拿到的项产出真实结果, 其余以 `ctx.Err()` 产出, 所以调用方总能发现结果不全
- **提前 `break` 不留 goroutine**: 内部会 `cancel`, 并在返回前等在飞的任务收尾
- **`fn` panic 不会终止进程**: 转成该项的 `*PanicError`, 带栈

## 代价

队头阻塞: 窗口只有 `threads` 大, 第 `next` 项交付之前不会派发更后面的项.
所以某一项特别慢时, 其余项最多再跑 `threads` 项就停下来等它.
这是「有序交付」+「内存有界」的必然结果.

`fn` 需要响应 `ctx`, 否则取消之后它要跑到自己结束才返回 (此时 `break` 会等它).

## threads

`threads <= 0` 按 1 处理, 大于 `len(items)` 按 `len(items)` 处理.
