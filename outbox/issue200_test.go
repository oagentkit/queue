package outbox

// 回归（queue#200）：WithLogger 只判 log != nil——typed-nil logger 绕过「nil
// 忽略」存入 q.log，janitor/handleRow 的日志调用在 nil 接收者上 PANIC。

import (
	"context"
	"testing"

	"github.com/oekit/logx"
)

// typedNilLogger 嵌入 logx.Logger 的 nil 指针壳：调用任何方法都会 panic。
type typedNilLogger struct{ logx.Logger }

// TestWithLoggerTypedNilNoPanic_Issue200 typed-nil logger 与 nil 同口径忽略：
// stale 行回收路径（janitor 的 q.log.Warn，worker.go:103）不得 panic。
func TestWithLoggerTypedNilNoPanic_Issue200(t *testing.T) {
	q := newTestQueue(t, func(q *Queue) {
		q.Register(Spec{Kind: "k"}, nopHandler)
	})
	var nl *typedNilLogger
	q.WithLogger(nl)
	if isNilLogger(q.log) {
		t.Fatal("typed-nil logger 应被忽略，保留原 logger")
	}
	_, err := q.db.Exec(`INSERT INTO agentkit_outbox (kind, dedup_key, payload, status, attempts, not_before, claimed_at, created_at)
VALUES ('k', 'key', '{}', 'running', 0, strftime('%s','now') - 100, strftime('%s','now') - 100, strftime('%s','now') - 100)`)
	if err != nil {
		t.Fatal(err)
	}
	q.janitor(context.Background(), Spec{Kind: "k", MaxAttempts: 3})
	status, attempts, _ := rowOf(t, q, "k", "key")
	if status != StatusPending || attempts != 1 {
		t.Fatalf("stale 行应回收为 pending attempts=1，实得 %s/%d", status, attempts)
	}
}
