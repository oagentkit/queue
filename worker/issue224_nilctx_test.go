package worker

// 回归测试（queue#224）：worker 公开 ctx 入口必须按同矩阵 nil-ctx 纪律兜底
// （nil ctx ⇒ context.Background()）。此前 Pool.Start(nil) panic 且 started 已置真
// 留下永久坏池，Pool.Close(nil) / LeaderElector.Close(nil) nil 解引用，
// LeaderElector.Start(nil) 竞选 goroutine 首个 tick 即 panic 退出。

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/logx"
)

// nilCtx 显式 nil ctx（绕开 staticcheck SA1012：本组用例测的就是调用方传 nil）。
var nilCtx context.Context

func noPanic224(t *testing.T, name string, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("%s panic: %v", name, r)
		}
	}()
	fn()
}

// TestPoolStartNilCtxNormalized_Issue224 Pool.Start(nil) 不 panic、能正常执行任务，
// 且之后 Close(nil) 也能正常收口（旧代码 Start 即 panic 且留下 started=true 坏池）。
func TestPoolStartNilCtxNormalized_Issue224(t *testing.T) {
	q := newMockQueue("task-1")
	ran := make(chan struct{}, 1)
	p := &Pool{
		Queue: q,
		Run: func(_ context.Context, taskID string) error {
			select {
			case ran <- struct{}{}:
			default:
			}
			return nil
		},
		N:   1,
		Log: logx.NewSlogLogger("test"),
	}
	noPanic224(t, "Pool.Start(nil)", func() { p.Start(nilCtx) })

	select {
	case <-ran:
	case <-time.After(3 * time.Second):
		t.Fatalf("Pool.Start(nil) 后 worker 未执行任务（started 状态可能未正确建立）")
	}

	var err error
	noPanic224(t, "Pool.Close(nil) after Start(nil)", func() { err = p.Close(nilCtx) })
	if err != nil {
		t.Fatalf("Pool.Close(nil) 应正常返回 nil，实得 %v", err)
	}
}

// TestPoolCloseNilCtxNormalized_Issue224 健康启动的 Pool 调 Close(nil) 不得 panic。
func TestPoolCloseNilCtxNormalized_Issue224(t *testing.T) {
	p := &Pool{Queue: newMockQueue(), N: 1, Log: logx.NewSlogLogger("test")}
	p.Start(context.Background())
	var err error
	noPanic224(t, "Pool.Close(nil)", func() { err = p.Close(nilCtx) })
	if err != nil {
		t.Fatalf("Pool.Close(nil) 应正常返回 nil，实得 %v", err)
	}
}

// TestLeaderStartNilCtxNormalized_Issue224 LeaderElector.Start(nil) 竞选必须正常
// 进行（旧代码 goroutine 首个 tick 即 nil 解引用 panic，IsLeader 恒 false）。
func TestLeaderStartNilCtxNormalized_Issue224(t *testing.T) {
	store := newMemLeaseStore()
	e := NewLeaderElector(store, "k", "h1", time.Minute, 10*time.Millisecond,
		WithLeaderLogger(logx.NewSlogLogger("test")))
	noPanic224(t, "LeaderElector.Start(nil)", func() { e.Start(nilCtx) })

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !e.IsLeader() {
		time.Sleep(5 * time.Millisecond)
	}
	if !e.IsLeader() {
		t.Fatalf("LeaderElector.Start(nil) 后应能当选（竞选 goroutine 不得因 nil ctx 退出）")
	}

	var err error
	noPanic224(t, "LeaderElector.Close(nil)", func() { err = e.Close(nilCtx) })
	if err != nil {
		t.Fatalf("LeaderElector.Close(nil) 应正常返回 nil，实得 %v", err)
	}
	if e.IsLeader() {
		t.Fatalf("Close(nil) 返回后 IsLeader 应为 false")
	}
}

// TestLeaderCloseNilCtxNormalized_Issue224 健康运行中的 LeaderElector 调 Close(nil)
// 不得 panic，且返回时已让位。
func TestLeaderCloseNilCtxNormalized_Issue224(t *testing.T) {
	store := newMemLeaseStore()
	e := NewLeaderElector(store, "k", "h2", time.Minute, 10*time.Millisecond,
		WithLeaderLogger(logx.NewSlogLogger("test")))
	e.Start(context.Background())
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !e.IsLeader() {
		time.Sleep(5 * time.Millisecond)
	}
	if !e.IsLeader() {
		t.Fatalf("前置条件失败：LeaderElector 未当选")
	}

	var err error
	noPanic224(t, "LeaderElector.Close(nil)", func() { err = e.Close(nilCtx) })
	if err != nil {
		t.Fatalf("LeaderElector.Close(nil) 应正常返回 nil，实得 %v", err)
	}
	if e.IsLeader() {
		t.Fatalf("Close(nil) 返回后 IsLeader 应为 false")
	}
}
