package worker

import "context"

// ctxOrBackground nil ctx 兜底（queue#224）：公开 API 遇 nil ctx 按
// context.Background() 处置——与同仓 outbox（queue#216）、同矩阵 toolgate/toolsched、
// guardx/netguard、tools/ptc（tools#380）同口径。
//
// nil ctx 的语义就是「没有 ctx」，不是调用方 bug：此前 Pool.Start(nil) 在置
// started 之后 context.WithCancel(nil) panic，留下 started=true 且 cancel 全 nil
// 的永久坏池；Pool.Close(nil) / LeaderElector.Close(nil) 在 select 求值
// ctx.Done() 时 nil 解引用；LeaderElector.Start(nil) 的竞选 goroutine 首次 tick
// 即 panic 退出（选主器静默不参选）。
func ctxOrBackground(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}
