package worker

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/logx"
)

// TestPoolCloseCancelsAllDerivedContextsOnCleanDrain #193 回归：干净排空路径
// （workers 在排空时限内全部退出）Close 返回后，Start 派生的三个子上下文
// （loopCtx / runCtx / hbCtx）必须全部已取消。修复前 case <-done 分支只调
// cancelLoop 与 cancelHB，cancelRun 仅在排空超时的硬取消分支调用——runCtx
// 永不取消，宿主父级上残留悬挂 context watcher goroutine（非 cancelCtx
// 父级）与 children 登记（可取消父级）随 Pool 生命周期累积。
func TestPoolCloseCancelsAllDerivedContextsOnCleanDrain(t *testing.T) {
	cases := []struct {
		name  string
		setup func(p *Pool, ran chan<- struct{})
	}{
		{
			name:  "空队列干净停机",
			setup: func(*Pool, chan<- struct{}) {},
		},
		{
			name: "任务排空后干净停机",
			setup: func(p *Pool, ran chan<- struct{}) {
				p.Queue = newMockQueue("task-1")
				p.Run = func(context.Context, string) error {
					close(ran)
					return nil
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ran := make(chan struct{})
			p := &Pool{Queue: newMockQueue(), N: 1, Log: logx.NewSlogLogger("test")}
			tc.setup(p, ran)
			p.Start(context.Background())
			type derived struct {
				name string
				ctx  context.Context
			}
			p.mu.Lock()
			ctxs := []derived{
				{"loopCtx", p.loopCtx},
				{"runCtx", p.runCtx},
				{"hbCtx", p.hbCtx},
			}
			p.mu.Unlock()
			if tc.name == "任务排空后干净停机" {
				select {
				case <-ran:
				case <-time.After(3 * time.Second):
					t.Fatal("任务未执行")
				}
			}
			if err := p.Close(stopCtx(t, 3*time.Second)); err != nil {
				t.Fatalf("干净停机应返回 nil: %v", err)
			}
			for _, d := range ctxs {
				if d.ctx == nil {
					t.Errorf("%s 未初始化", d.name)
					continue
				}
				if d.ctx.Err() == nil {
					t.Errorf("干净 Close 后 %s 仍未被取消（#193：派生上下文泄漏）", d.name)
				}
			}
		})
	}
}
