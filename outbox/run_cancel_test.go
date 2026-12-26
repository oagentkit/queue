package outbox

import (
	"context"
	"testing"
	"time"
)

// TestRunCancelReleasesInFlightWithoutConsumingAttempts 回归（queue#186）：
// 正常停机（Run ctx 取消）时，遵守 ctx 的在途 handler 返回 ctx.Err() 不得
// 被记成业务失败——行释放回 pending、attempts 不消耗、不进死信（MaxAttempts=1）。
func TestRunCancelReleasesInFlightWithoutConsumingAttempts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{})
	q := newTestQueue(t, func(q *Queue) {
		q.Register(Spec{Kind: "wb", MaxAttempts: 1}, func(hctx context.Context, _ []byte) error {
			close(started)
			<-hctx.Done()
			return hctx.Err()
		})
		q.WithPollInterval(5 * time.Millisecond)
	})
	runDone := make(chan struct{})
	go func() { q.Run(ctx); close(runDone) }()
	if err := q.Enqueue(ctx, "wb", "k", "payload"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("handler 未在预期时间内启动")
	}
	cancel()
	select {
	case <-runDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Run 未随 ctx 取消返回")
	}
	status, attempts, payload := rowOf(t, q, "wb", "k")
	if status != StatusPending || attempts != 0 || payload != `"payload"` {
		t.Fatalf("停机释放后 = (%s,%d,%s), want (pending,0,\"payload\")——停机不得消耗预算或进死信", status, attempts, payload)
	}
	// 下一实例可立即重新认领（not_before=now）。
	row, ok, err := q.claimDue(context.Background(), "wb", 1)
	if err != nil || !ok || string(row.payload) != `"payload"` {
		t.Fatalf("停机释放的行应可被重新认领: ok=%v err=%v", ok, err)
	}
}

// TestHandlerOwnCancelStillBusinessFailure 对照：Run ctx 未取消时，handler
// 自己返回 context.Canceled（自有 deadline/cancel）仍按业务失败计。
func TestHandlerOwnCancelStillBusinessFailure(t *testing.T) {
	ctx := context.Background()
	var spec Spec
	q := newTestQueue(t, func(q *Queue) {
		q.Register(Spec{Kind: "wb", MaxAttempts: 2}, nopHandler)
		spec = q.snapshotKinds()["wb"].spec
	})
	if err := q.Enqueue(ctx, "wb", "k", nil); err != nil {
		t.Fatal(err)
	}
	row, ok, err := q.claimDue(ctx, "wb", spec.MaxAttempts)
	if err != nil || !ok {
		t.Fatalf("应可认领: ok=%v err=%v", ok, err)
	}
	q.handleRow(ctx, spec, func(context.Context, []byte) error { return context.Canceled }, row)
	status, attempts, _ := rowOf(t, q, "wb", "k")
	if status != StatusPending || attempts != 1 {
		t.Fatalf("Run ctx 未取消时 handler 自返 Canceled 应按业务失败计: (%s,%d), want (pending,1)", status, attempts)
	}
}
