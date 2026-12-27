package worker

import (
	"testing"
	"time"

	"github.com/oekit/logx"
)

// typedNilLogger 通过嵌入接口实现 logx.Logger；nil 指针调用任何方法都会因
// 解引用嵌入字段而 panic（用于验证 typed-nil logger 被归一成缺省 logger）。
type typedNilLogger struct{ logx.Logger }

// NewLeaderElector 的 store 参数为 typed-nil LeaseStore 时必须在构造期 panic
// （与 nil 同口径），不得放行到后台竞选 goroutine 才炸。
func TestNewLeaderElectorRejectsTypedNilStore(t *testing.T) {
	var store *countingLeaseStore
	defer func() {
		if recover() == nil {
			t.Fatal("typed-nil LeaseStore 必须在构造期 panic")
		}
	}()
	_ = NewLeaderElector(store, "k", "h", time.Second, 100*time.Millisecond)
}

// WithLeaderLogger 收到 typed-nil logger 时按「未注入」回落缺省 logger，
// 且后续日志调用不 panic。
func TestWithLeaderLoggerTypedNilFallsBack(t *testing.T) {
	var l *typedNilLogger
	e := NewLeaderElector(newMemLeaseStore(), "k", "h", time.Second, 100*time.Millisecond, WithLeaderLogger(l))
	if e.log == nil {
		t.Fatal("logger 仍须有缺省实现")
	}
	e.log.Debug("typed-nil leader logger 回落缺省")
}

// Pool.Log 为 typed-nil logger 时 logger() 返回缺省 logger，不 panic。
func TestPoolTypedNilLoggerFallsBack(t *testing.T) {
	var l *typedNilLogger
	p := &Pool{Log: l}
	if p.logger() == nil {
		t.Fatal("logger() 不得返回 nil")
	}
	p.logger().Debug("typed-nil pool logger 回落缺省")
}
