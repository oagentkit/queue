package sqlqueue

import (
	"context"
	"errors"
	"testing"
	"time"
)

// staleAfter 校验（oagentkit/queue#204）。
//
// 失效形态：ResetRunningToPending 的失联判据是 heartbeat_at < now - staleAfter。
// staleAfter 为负值或 0 时谓词恒真——把心跳新鲜的在跑任务也复位回 pending，另一
// 副本立即重领，原 worker 仍在执行，同一条任务双跑且无故障前提、无告警。
// 本文件钉住：非正 staleAfter 在触库前返回 ErrInvalidStaleAfter，在跑行不动；
// 正 staleAfter 语义不变（新鲜不动、失联复位）。
func TestResetRunningToPendingRejectsNonPositiveStaleAfter(t *testing.T) {
	ctx := context.Background()
	s := testStore(t, "runner-a")
	if err := s.Enqueue(ctx, "t1"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := s.ClaimNextPending(ctx); err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}

	for _, d := range []time.Duration{0, -time.Nanosecond, -time.Minute} {
		n, err := s.ResetRunningToPending(ctx, d)
		if !errors.Is(err, ErrInvalidStaleAfter) {
			t.Fatalf("staleAfter=%v 应返回 ErrInvalidStaleAfter，得到 n=%d err=%v", d, n, err)
		}
		if n != 0 {
			t.Fatalf("staleAfter=%v 应 0 行复位，得到 %d", d, n)
		}
		// 校验必须在触库之前：在跑行的状态与归属不得被改动。
		var status, runner string
		var attempts int
		if err := s.db.QueryRowContext(ctx,
			`SELECT status, runner_id, attempts FROM agentkit_task WHERE task_id='t1'`).
			Scan(&status, &runner, &attempts); err != nil {
			t.Fatal(err)
		}
		if status != StatusRunning || runner != "runner-a" || attempts != 1 {
			t.Fatalf("staleAfter=%v 后行被改动: status=%q runner=%q attempts=%d", d, status, runner, attempts)
		}
	}

	// 对照：正阈值下新鲜心跳不被复位（既有语义不变）。
	n, err := s.ResetRunningToPending(ctx, 90*time.Second)
	if err != nil || n != 0 {
		t.Fatalf("新鲜心跳不应复位: n=%d err=%v", n, err)
	}
	// 心跳回拨后正阈值照常复位。
	if _, err := s.db.ExecContext(ctx,
		`UPDATE agentkit_task SET heartbeat_at = strftime('%s','now') - 3600 WHERE task_id='t1'`); err != nil {
		t.Fatal(err)
	}
	n, err = s.ResetRunningToPending(ctx, 90*time.Second)
	if err != nil || n != 1 {
		t.Fatalf("失联行应复位 1 条: n=%d err=%v", n, err)
	}
}
