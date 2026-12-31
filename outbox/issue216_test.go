package outbox

import (
	"context"
	"testing"
	"time"
)

// nilCtx 返回 typed-nil context，用于验证公开 API 的 nil-ctx 兜底（queue#216）。
// 经函数间接传 nil 而非字面量，避免 staticcheck SA1012 对字面量 nil 的误报。
func nilCtx() context.Context { return nil }

// TestEnqueueLaterHealthMigrateNilCtxNoPanic_Issue216 回归（queue#216）：
// Enqueue/Later/Health/Migrate 遇 nil ctx 不得把 nil 透传给 database/sql
// 裸 panic——按 context.Background() 兜底（与矩阵工具调度同口径）。
func TestEnqueueLaterHealthMigrateNilCtxNoPanic_Issue216(t *testing.T) {
	q := New(testDB(t), SQLite)
	q.Register(Spec{Kind: "k"}, nopHandler)
	if err := q.Migrate(nilCtx()); err != nil {
		t.Fatalf("Migrate(nil) 应走 Background 兜底并成功: %v", err)
	}
	if err := q.Enqueue(nilCtx(), "k", "e1", map[string]any{"n": 1}); err != nil {
		t.Fatalf("Enqueue(nil) 不应 panic/报错: %v", err)
	}
	if err := q.Later(nilCtx(), "k", "l1", "payload", time.Second); err != nil {
		t.Fatalf("Later(nil) 不应 panic/报错: %v", err)
	}
	h, err := q.Health(nilCtx())
	if err != nil {
		t.Fatalf("Health(nil) 不应 panic/报错: %v", err)
	}
	if h.Pending != 2 {
		t.Fatalf("Health(nil) 应读到 2 条 pending，实得 %+v", h)
	}
	if err := q.Enqueue(context.Background(), "k", "e2", nil); err != nil {
		t.Fatalf("兜底不应影响正常 ctx 调用: %v", err)
	}
}

// TestRunNilCtxNoPanic_Issue216 回归（queue#216）：Run(nil) 原先在
// context.WithCancel(nil) 直接 panic；改为 Background 兜底后应正常进入投递
// 循环并完成 handler（含清账）。
func TestRunNilCtxNoPanic_Issue216(t *testing.T) {
	started := make(chan struct{})
	q := newTestQueue(t, func(q *Queue) {
		q.Register(Spec{Kind: "k", Concurrency: 1, MaxAttempts: 1}, func(ctx context.Context, _ []byte) error {
			close(started)
			return nil
		})
		// 长轮询：handler 完成后 sweep 休眠，测试结束不留下热循环。
		q.WithPollInterval(time.Hour)
	})
	if err := q.Enqueue(context.Background(), "k", "key", "payload"); err != nil {
		t.Fatal(err)
	}
	panicked := make(chan any, 1)
	go func() {
		defer func() { panicked <- recover() }()
		q.Run(nilCtx())
	}()
	select {
	case p := <-panicked:
		t.Fatalf("Run(nil) 不得 panic: %v", p)
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("Run(nil) 未进入投递循环（既未 panic 也未执行 handler）")
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		if rowCount(t, q) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("Run(nil) 投递完成后行应被清账")
		}
		select {
		case p := <-panicked:
			t.Fatalf("Run(nil) 运行中 panic: %v", p)
		case <-time.After(5 * time.Millisecond):
		}
	}
}
