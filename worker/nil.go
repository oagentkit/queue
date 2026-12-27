package worker

import (
	"reflect"

	"github.com/oekit/logx"
)

// isNilValue 接口值的 nil 判定（含包装在接口里的 typed-nil 指针）。
// 只判 == nil 会放行 typed-nil，随后在 nil 接收者方法上解引用 panic。
func isNilValue(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface, reflect.Func:
		return rv.IsNil()
	}
	return false
}

// isNilLogger 报告注入 logger 是否为 nil 或 typed-nil：typed-nil 与「未注入」
// 同口径回落缺省 logger，而不是在 nil 接收者的日志方法上 panic。
func isNilLogger(l logx.Logger) bool { return isNilValue(l) }
